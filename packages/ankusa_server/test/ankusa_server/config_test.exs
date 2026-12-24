defmodule AnkusaServer.ConfigTest do
  @moduledoc """
  The config file is the operator interface, so this suite is written from the
  operator's side: does my file load, does the variable I left unset fail by
  name, does the env var I set actually win, and does printing the config leak
  a secret.

  Every case goes through `load!/1` with an explicit `env:` map, so nothing here
  depends on the developer's real environment.
  """

  use ExUnit.Case, async: true

  alias AnkusaGatewayServer.{ConfigError, Document}
  alias AnkusaServer.Config

  @fixture_env %{
    "S3_BUCKET" => "fixture-bucket",
    "S3_REGION" => "us-east-1",
    "S3_ENDPOINT" => "https://s3.fixture.invalid",
    "AWS_ACCESS_KEY_ID" => "fixture-key-id",
    "AWS_SECRET_ACCESS_KEY" => "fixture-s3-secret",
    "GCS_BUCKET" => "fixture-gcs-bucket",
    "STRIPE_WHSEC" => "whsec_fixture-stripe-secret",
    "SINK_URL" => "https://sink.fixture.invalid/hooks",
    "SINK_WHSEC" => "whsec_c2luay1maXh0dXJl",
    "RABBITMQ_URL" => "amqp://ankusa:fixture-rabbit-password@rabbitmq:5672",
    "RABBITMQ_EXCHANGE" => "ankusa.hooks",
    "KAFKA_BROKERS" => "redpanda:9092",
    "KAFKA_TOPIC" => "ankusa.hooks",
    "KAFKA_USERNAME" => "ankusa",
    "KAFKA_SASL_PASSWORD" => "fixture-kafka-password",
    "NATS_SERVERS" => "nats:4222",
    "NATS_SUBJECT" => "ankusa.hooks",
    "NATS_USERNAME" => "ankusa",
    "NATS_PASSWORD" => "fixture-nats-password",
    # A password in the URL userinfo: the printed config must redact it.
    "REDIS_SINK_URL" => "redis://:fixture-redis-password@redis:6379",
    "SQS_QUEUE_URL" => "https://sqs.us-east-1.amazonaws.com/000000000000/fixture.fifo",
    "STANDARD_WEBHOOKS_SECRET" => "whsec_Zml4dHVyZQ==",
    "GITHUB_WEBHOOK_SECRET" => "fixture-github-secret",
    "GCP_TOKEN" => "fixture-gcp-token",
    "CLAIM_CHECK_TOKEN" => "fixture-claim-check-token"
  }

  @fixture_secrets ~w(fixture-s3-secret
                      whsec_fixture-stripe-secret fixture-rabbit-password
                      fixture-kafka-password fixture-nats-password fixture-github-secret
                      fixture-redis-password fixture-gcp-token fixture-claim-check-token
                      whsec_Zml4dHVyZQ== whsec_c2luay1maXh0dXJl)

  # ── the shipped configs ─────────────────────────────────────────────────────

  test "every shipped config loads" do
    for path <- shipped_configs() do
      assert %Ankusa.Config{} = Config.load!(path: path, env: @fixture_env).config,
             "#{path} did not load"
    end
  end

  test "the reference config spells out the whole schema" do
    config = Config.load!(path: "config-examples/reference.yml", env: @fixture_env).config

    assert Map.delete(config.admin, :auth) == %{
             enabled: true,
             port: 4002,
             ip: "127.0.0.1",
             gauge_interval_ms: 15_000,
             tls: nil
           }

    # The reference spells the auth blocks out at their defaults.
    for auth <- [config.admin.auth, config.routes.admin.auth] do
      assert %{mode: :none, allow_insecure: false, tokens: [], mtls: %{subject_map: %{}}} = auth
    end

    assert config.quarantine ==
             %{
               burst: 100,
               rate: 20,
               max_bytes: 1_073_741_824,
               retention_days: 14,
               hold_total_bytes: 1_073_741_824,
               hold_max_hooks: 10_000,
               hold_max_bytes: 67_108_864,
               hold_rate: 20,
               hold_burst: 100
             }

    assert config.store_headers == Ankusa.Edge.StoredHeaders.default()
    assert config.route_resolver == {Ankusa.RouteResolver.Path, [prefix: ["webhooks"]]}
    assert {Ankusa.SourceStore.Static, opts} = config.source_store
    assert Map.keys(opts[:sources]) |> Enum.sort() == ["github", "open", "standard", "stripe"]

    %{verifier: {Ankusa.Verifier.Hmac, stripe_opts}, sinks: sinks} =
      source_from(config, "stripe")

    assert stripe_opts[:scheme] == :stripe
    assert stripe_opts[:secret] == @fixture_env["STRIPE_WHSEC"]
    assert stripe_opts[:tolerance] == 300

    assert Enum.map(sinks, &elem(&1, 0)) == [
             Ankusa.Sink.Log,
             Ankusa.Sink.Http,
             Ankusa.Sink.RabbitMQ,
             Ankusa.Sink.Kafka,
             Ankusa.Sink.NATS,
             Ankusa.Sink.Redis,
             Ankusa.Sink.SQS,
             Ankusa.Sink.GooglePubSub
           ]

    {Ankusa.Sink.Http, http_opts} = Enum.at(sinks, 1)
    assert http_opts[:secret] == @fixture_env["SINK_WHSEC"]
    assert http_opts[:max_response_bytes] == 65_536

    assert %{
             sink_concurrency: 8,
             breaker_failures: 5,
             breaker_open_ms: 30_000,
             breaker_max_open_ms: 300_000,
             tenants: %{
               default: %{max_inflight: 1024, max_inflight_bytes: 33_554_432, concurrency: 16}
             }
           } = config.dispatch

    assert config.batcher.max_queue_bytes == 268_435_456
    assert config.listener.ready_sink_error_window_ms == 5_000
    assert config.listener.drain_delay_ms == 5_000
    assert config.listener.drain_timeout_ms == 30_000
    assert config.listener.ready_min_free_bytes == nil
    assert config.queue.max_oldest_due_ms == nil
    assert config.storage.key_prefix == ""

    assert %{
             blob_stores: nil,
             placement: :ordered,
             key_layout: :flat,
             store_cooldown_ms: 30_000,
             read_deadline_ms: 5_000,
             read_timeout_ms: 3_000,
             read_retries: 1,
             read_max_inflight: 48,
             read_queue_max: 256,
             read_cache_bytes: 134_217_728,
             read_cache_max_entry_bytes: 1_048_576,
             ref_signing_keys: [],
             ref_ttl_ms: nil,
             accept_unsigned_refs: nil
           } = config.claim_check

    # The gateway's section, at its defaults, for a node that runs it.
    gateway =
      Config.load!(
        path: "config-examples/reference.yml",
        env: Map.put(@fixture_env, "ANKUSA_ROLES", "edge,dispatch,storage,claim_check")
      ).gateway

    assert %Ankusa.Gateway.Config{
             port: 4001,
             ip: "127.0.0.1",
             tls: nil,
             max_concurrent_requests: 1024,
             auth: %{allow_insecure: false, authenticators: []},
             claims: %{enabled: true, policy: "claims", integrity_check: :manifest}
           } = gateway
  end

  test "tracing is off by default, takes an endpoint and a ratio, and names a mistake" do
    demo = "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"
    tracing = fn yaml -> Config.load!(path: tmp_config(yaml <> demo), env: %{}).tracing end

    assert tracing.("") ==
             %{enabled: false, otlp_endpoint: "http://localhost:4318", sample_ratio: 1.0}

    # the reference spells the defaults out
    reference = Config.load!(path: "config-examples/reference.yml", env: @fixture_env).tracing

    assert reference == %{
             enabled: false,
             otlp_endpoint: "http://localhost:4318",
             sample_ratio: 1.0
           }

    assert tracing.("""
           tracing:
             enabled: true
             otlp_endpoint: https://collector.example:4318/prefix
             sample_ratio: 0.25
           """) ==
             %{
               enabled: true,
               otlp_endpoint: "https://collector.example:4318/prefix",
               sample_ratio: 0.25
             }

    # an integer ratio is a float: 0 and 1 are the ends
    assert tracing.("tracing: {sample_ratio: 1}\n").sample_ratio === 1.0
    assert tracing.("tracing: {sample_ratio: 0}\n").sample_ratio === 0.0
    assert tracing.("tracing: {sample_ratio: \"0.5\"}\n").sample_ratio === 0.5

    failure = fn yaml ->
      assert_raise(ConfigError, fn -> tracing.(yaml) end).message
    end

    assert failure.("tracing: {sample_ratio: 1.5}\n") ==
             "tracing.sample_ratio: expected a number from 0 to 1, got 1.5"

    assert failure.("tracing: {sample_ratio: -0.1}\n") ==
             "tracing.sample_ratio: expected a number from 0 to 1, got -0.1"

    assert failure.("tracing: {sample_ratio: high}\n") ==
             ~s(tracing.sample_ratio: expected a number, got "high")

    assert failure.("tracing: {enabled: maybe}\n") ==
             ~s(tracing.enabled: expected a boolean, got "maybe")

    assert failure.("tracing: {endpoint: x}\n") == ~s(tracing: unknown key "endpoint")

    # an endpoint is refused without being echoed: it may carry a password
    for bad <- ["collector:4318", "ftp://collector", "http://", "http://user:secret@collector"] do
      message = failure.("tracing: {otlp_endpoint: \"#{bad}\"}\n")
      assert message =~ "tracing.otlp_endpoint: expected an http:// or https:// URL"
      refute message =~ "secret"
    end
  end

  test "the baked image config is the demo: admin on, one open source" do
    config = Config.load!(path: "rel/ankusa.yml", env: %{}).config

    assert Map.delete(config.admin, :auth) == %{
             enabled: true,
             port: 4002,
             ip: "127.0.0.1",
             gauge_interval_ms: 15_000,
             tls: nil
           }

    assert config.admin.auth.mode == :none

    assert {Ankusa.SourceStore.Static, opts} = config.source_store
    assert Map.keys(opts[:sources]) == ["demo"]
  end

  # ── interpolation ───────────────────────────────────────────────────────────

  test "an unset variable fails by its dotted key, unless the file gave a default" do
    path =
      tmp_config("""
      sources:
        stripe:
          verify: {type: stripe, secret: "${STRIPE_WHSEC}"}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "sources.stripe.verify.secret: ${STRIPE_WHSEC} is not set"

    fallback =
      tmp_config("""
      http:
        port: "${PORT_THAT_IS_NOT_SET:-4711}"
      log:
        level: "${LOG_LEVEL:-debug}"
      sources:
        demo:
          verify: {type: none}
          sinks: [{type: log}]
      """)

    loaded = Config.load!(path: fallback, env: %{})
    assert loaded.config.port == 4711
    assert loaded.log.level == :debug

    loaded = Config.load!(path: fallback, env: %{"PORT_THAT_IS_NOT_SET" => "5000"})
    assert loaded.config.port == 5000
  end

  test "a variable set to the empty string is still set" do
    path = tmp_config("node: {data_dir: \"${DATA_DIR}\"}\n")

    assert Config.load!(path: path, env: %{"DATA_DIR" => ""}).config.data_dir == ""
  end

  test "an empty default makes a variable optional" do
    path = tmp_config("node: {data_dir: \"${DATA_DIR:-}\"}\n")

    assert Config.load!(path: path, env: %{}).config.data_dir == ""
  end

  test "a ${…} that is not a variable reference fails instead of staying literal" do
    path =
      tmp_config("""
      sources:
        stripe:
          verify: {type: stripe, secret: "${stripe_secret}"}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end

    assert error.message ==
             "sources.stripe.verify.secret: unresolved ${…} (use ${NAME}, ${NAME:-default}, " <>
               "${file:/abs/path} or ${sm:<provider>:<ref>}; variable names are [A-Z0-9_]+; " <>
               "use ${NAME:-} for an empty default)"
  end

  test "a substituted value may itself contain ${" do
    path =
      tmp_config("""
      sources:
        stripe:
          verify: {type: stripe, secret: "${STRIPE_WHSEC}"}
          sinks: [{type: log}]
      """)

    loaded = Config.load!(path: path, env: %{"STRIPE_WHSEC" => "whsec_a${b}c"})
    %{verifier: {_hmac, opts}} = source_from(loaded.config, "stripe")
    assert opts[:secret] == "whsec_a${b}c"
  end

  test "a verify secret that does not decode fails the load, naming the source" do
    path =
      tmp_config("""
      sources:
        hooks:
          verify: {type: standard_webhooks, secret: "whsec_!!!"}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "source hooks: verifier secret is missing or undecodable"
  end

  test "an out-of-range number fails the load with core's message" do
    path =
      tmp_config(
        "batcher: {partitions: 0}\nsources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"
      )

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "batcher.partitions must be a positive integer, got 0"
  end

  test "claim_check.store and storage.key_prefix land in core's config" do
    path =
      tmp_config("""
      storage: {key_prefix: "node-a/"}
      claim_check:
        store:
          type: s3
          s3: {bucket: claims, region: us-east-1, session_token: tok}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    config = Config.load!(path: path, env: %{}).config
    assert config.storage.key_prefix == "node-a/"

    assert [{Ankusa.Gateway.BlobStore.S3, opts}] = config.claim_check.blob_stores
    assert opts[:bucket] == "claims"
    assert opts[:session_token] == "tok"
    assert config.storage.blob_store == {Ankusa.BlobStore.LocalFS, []}
  end

  test "claim_check.stores lands as blob_stores in list order, with placement, layout and cooldown" do
    path =
      tmp_config("""
      claim_check:
        stores:
          - type: s3
            s3: {bucket: claims-east, region: us-east-1}
          - type: gcs
            gcs: {bucket: claims-gcs, auth: none}
        placement: hash
        key_layout: sharded
        store_cooldown_ms: 5000
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    cc = Config.load!(path: path, env: %{}).config.claim_check

    assert [{Ankusa.Gateway.BlobStore.S3, s3}, {Ankusa.Gateway.BlobStore.GCS, gcs}] =
             cc.blob_stores

    assert {s3[:bucket], s3[:region]} == {"claims-east", "us-east-1"}
    assert gcs[:bucket] == "claims-gcs"
    assert {cc.placement, cc.key_layout, cc.store_cooldown_ms} == {:hash, :sharded, 5000}
  end

  test "gateway.claims.integrity_check takes off or manifest" do
    for {value, expected} <- [{"off", :off}, {"manifest", :manifest}] do
      path =
        tmp_config("""
        config_version: 2
        node: {roles: [claim_check]}
        gateway: {claims: {integrity_check: #{value}}}
        """)

      assert Config.load!(path: path, env: %{}).gateway.claims.integrity_check == expected
    end
  end

  test "unset or null, claim_check keeps core's store, placement, layout and cooldown defaults" do
    for section <- ["", "claim_check: {store: null, stores: null}\n"] do
      path =
        tmp_config(section <> "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

      cc = Config.load!(path: path, env: %{}).config.claim_check

      assert {cc.blob_stores, cc.placement, cc.key_layout, cc.store_cooldown_ms} ==
               {nil, :ordered, :flat, 30_000}
    end
  end

  test "an s3 or gcs store takes the object-store transport options, and core's ranges name a bad one" do
    path =
      tmp_config("""
      storage:
        type: s3
        s3: {bucket: b, region: r, op_deadline_ms: 90000, upload_timeout_ms: 45000, multipart_threshold_bytes: 16777216, pool_size: 64, breaker_failures: 3}
      claim_check:
        store:
          type: gcs
          gcs: {bucket: c, auth: none, pool_count: 2, pool_timeout: 2000, retries: 4}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    config = Config.load!(path: path, env: %{}).config

    assert {Ankusa.Gateway.BlobStore.S3, s3} = config.storage.blob_store
    assert s3[:op_deadline_ms] == 90_000
    assert s3[:upload_timeout_ms] == 45_000
    assert s3[:multipart_threshold_bytes] == 16_777_216
    assert s3[:pool_size] == 64
    assert s3[:breaker_failures] == 3

    assert [{Ankusa.Gateway.BlobStore.GCS, gcs}] = config.claim_check.blob_stores
    assert {gcs[:pool_count], gcs[:pool_timeout], gcs[:retries]} == {2, 2000, 4}

    # Core's range check runs when the file loads, and names the store and the key.
    bad =
      tmp_config("""
      storage:
        type: s3
        s3: {bucket: b, region: r, op_deadline_ms: 10}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: bad, env: %{}) end

    assert error.message ==
             "storage.blob_store: op_deadline_ms must be an integer from 1000 to 3600000, got 10"
  end

  test "claim_check read keys land in core's config, and core's ranges name a bad one" do
    path =
      tmp_config("""
      claim_check: {read_deadline_ms: 2500, read_cache_bytes: 0, read_queue_max: 0}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    cc = Config.load!(path: path, env: %{}).config.claim_check
    assert {cc.read_deadline_ms, cc.read_cache_bytes, cc.read_queue_max} == {2500, 0, 0}

    path =
      tmp_config("""
      claim_check: {read_timeout_ms: 0}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "claim_check.read_timeout_ms must be a positive integer, got 0"
  end

  test "claim_check signing keys, ttl and unsigned policy land in core's config, the request cap in the gateway's" do
    path =
      tmp_config("""
      config_version: 2
      node: {roles: [edge, dispatch, storage, claim_check]}
      claim_check:
        ref_signing_keys: ["#{String.duplicate("a", 16)}", "#{String.duplicate("b", 16)}"]
        ref_ttl_ms: 3600000
        accept_unsigned_refs: true
      gateway: {max_concurrent_requests: 0}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    loaded = Config.load!(path: path, env: %{})
    cc = loaded.config.claim_check

    assert cc.ref_signing_keys == [String.duplicate("a", 16), String.duplicate("b", 16)]
    assert {cc.ref_ttl_ms, cc.accept_unsigned_refs} == {3_600_000, true}
    assert loaded.gateway.max_concurrent_requests == 0

    # one comma-separated string, the form `${VAR}` carries
    path =
      tmp_config("""
      claim_check: {ref_signing_keys: "#{String.duplicate("a", 16)}, #{String.duplicate("b", 16)}"}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    cc = Config.load!(path: path, env: %{}).config.claim_check
    assert cc.ref_signing_keys == [String.duplicate("a", 16), String.duplicate("b", 16)]

    # empty or null is "no signing"
    for empty <- ["[]", "null", ~s("")] do
      path =
        tmp_config("""
        claim_check: {ref_signing_keys: #{empty}, accept_unsigned_refs: null, ref_ttl_ms: null}
        sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
        """)

      cc = Config.load!(path: path, env: %{}).config.claim_check
      assert {cc.ref_signing_keys, cc.accept_unsigned_refs, cc.ref_ttl_ms} == {[], nil, nil}
    end
  end

  test "claim_check ref keys: core's ranges name a bad one" do
    for {yaml, message} <- [
          {"{ref_ttl_ms: 0}", "claim_check.ref_ttl_ms must be nil or a positive integer, got 0"},
          {"{accept_unsigned_refs: maybe}",
           ~s(claim_check.accept_unsigned_refs: expected a boolean, got "maybe")}
        ] do
      path =
        tmp_config("""
        claim_check: #{yaml}
        sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message, yaml
    end
  end

  test "claim_check store/stores mistakes fail the load, naming the key" do
    for {yaml, message} <- [
          {"claim_check: {store: {type: local}, stores: [{type: local}]}",
           "claim_check: store and stores are exclusive; list every store under stores"},
          {"claim_check: {stores: []}", "claim_check.stores: must not be empty"},
          {"claim_check: {stores: {type: local}}",
           ~s(claim_check.stores: expected a list of stores, got %{"type" => "local"})},
          {"claim_check: {stores: [local]}",
           ~s(claim_check.stores[0]: expected a mapping, got "local")},
          {"claim_check: {stores: [{type: local, bucket: x}]}",
           ~s(claim_check.stores[0]: unknown key "bucket")},
          {"claim_check: {placement: nope}",
           ~s(claim_check.placement: unknown value "nope"; expected one of ordered, hash)},
          {"claim_check: {key_layout: hashed}",
           ~s(claim_check.key_layout: unknown value "hashed"; expected one of flat, sharded)},
          {"gateway: {claims: {integrity_check: sha1}}",
           ~s(gateway.claims.integrity_check: unknown value "sha1"; expected one of off, manifest)},
          {"gateway: {max_concurrent_requests: -1}",
           "gateway.max_concurrent_requests must be a non-negative integer, got -1"}
        ] do
      path =
        tmp_config(yaml <> "\nsources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "the backup section lands in core's config, the env flag overrides it, unknown keys are named" do
    path =
      tmp_config("""
      backup:
        enabled: true
        interval_ms: 30000
        keep: 5
        store: {type: s3, s3: {bucket: b, region: r}}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    backup = Config.load!(path: path, env: %{}).config.backup
    assert %{enabled: true, interval_ms: 30_000, keep: 5} = backup
    assert {Ankusa.Gateway.BlobStore.S3, opts} = backup.blob_store
    assert opts[:bucket] == "b"
    assert opts[:region] == "r"

    # Off by default, and the storage bucket unless a store is named.
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")
    assert %{enabled: false, blob_store: nil} = Config.load!(path: path, env: %{}).config.backup

    assert Config.load!(path: path, env: %{"ANKUSA_BACKUP_ENABLED" => "true"}).config.backup.enabled

    path = tmp_config("backup: {enabled: true, foo: 1}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(backup: unknown key "foo")

    path = tmp_config("backup: {keep: 0}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "backup.keep must be a positive integer, got 0"
  end

  test "backup verify, signing, secondary and freshness keys land in core's config" do
    key1 = String.duplicate("a", 40)
    key2 = String.duplicate("b", 40)

    path =
      tmp_config("""
      backup:
        enabled: true
        timeout_ms: 5000
        verify_interval_ms: 600000
        final_timeout_ms: 10000
        max_age_ms: 300000
        require_fresh: true
        signing_key: ["${KEY1}", "${KEY2}"]
        secondary: {type: s3, s3: {bucket: dr, region: eu-west-1}}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    backup = Config.load!(path: path, env: %{"KEY1" => key1, "KEY2" => key2}).config.backup

    assert %{
             timeout_ms: 5000,
             verify_interval_ms: 600_000,
             final_timeout_ms: 10_000,
             max_age_ms: 300_000,
             require_fresh: true,
             signing_key: [^key1, ^key2]
           } = backup

    assert {Ankusa.Gateway.BlobStore.S3, opts} = backup.secondary
    assert opts[:bucket] == "dr"
    assert opts[:region] == "eu-west-1"

    # One comma-separated string is a list too; none leaves manifests unsigned.
    path = tmp_config("backup: {signing_key: \"${KEYS}\"}\n")

    assert Config.load!(path: path, env: %{"KEYS" => key1 <> "," <> key2}).config.backup.signing_key ==
             [key1, key2]

    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

    assert %{signing_key: [], secondary: nil, verify_interval_ms: nil, max_age_ms: nil} =
             Config.load!(path: path, env: %{}).config.backup

    path = tmp_config("backup: {require_fresh: true}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "backup.require_fresh needs backup.max_age_ms"

    path =
      tmp_config(
        "backup: {secondary: {type: gcs, gcs: {bucket: b, auth: none, sse: {type: kms}}}}\n"
      )

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == "backup.secondary: sse type :kms needs a key_id on gcs"
  end

  @kek Base.encode64(:binary.copy(<<7>>, 32))
  @kek_old Base.encode64(:binary.copy(<<8>>, 32))

  test "secrets.kek and kek_previous reach core's config through ${VAR}, and are never printed" do
    path =
      tmp_config("""
      secrets:
        kek: ${SECRETS_KEK}
        kek_previous: ${SECRETS_PREVIOUS:-}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    env = %{"SECRETS_KEK" => "prod-1:" <> @kek}
    config = Config.load!(path: path, env: env).config
    assert config.secrets == %{kek: "prod-1:" <> @kek, kek_previous: [], kek_provider: nil}

    env = Map.put(env, "SECRETS_PREVIOUS", "old-1:#{@kek_old}, #{@kek_old}x")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: env) end
    assert error.message =~ "secrets.kek_previous must be a base64-encoded 32-byte key"
    refute error.message =~ @kek_old

    env = Map.put(env, "SECRETS_PREVIOUS", "old-1:" <> @kek_old)
    config = Config.load!(path: path, env: env).config
    assert config.secrets.kek_previous == ["old-1:" <> @kek_old]

    printed = print_config(path, env)
    refute printed =~ @kek
    refute printed =~ @kek_old
    assert printed =~ ~s("secrets")
  end

  test "without a secrets section nothing is encrypted, as before" do
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

    assert Config.load!(path: path, env: %{}).config.secrets == %{
             kek: nil,
             kek_previous: [],
             kek_provider: nil
           }
  end

  test "secrets mistakes fail the load, naming the key and never the value" do
    demo = "\nsources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    for {yaml, message} <- [
          {"secrets: {kek: not-base64!}", "secrets.kek must be a base64-encoded 32-byte key"},
          {~s(secrets: {kek: ""}), "secrets.kek must be a base64-encoded 32-byte key"},
          {"secrets: {kek: #{@kek}, extra: 1}", ~s(secrets: unknown key "extra")},
          {"secrets: {kek: [a]}", "secrets.kek: expected a string"},
          {"secrets: {kek_previous: [#{@kek_old}]}",
           "secrets.kek_previous needs secrets.kek or secrets.kek_provider"}
        ] do
      path = tmp_config(yaml <> demo)
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ message
      refute error.message =~ @kek
    end
  end

  test "sse on s3 and gcs stores lands in core's config for storage, backup and claim stores" do
    path =
      tmp_config("""
      storage:
        type: s3
        s3: {bucket: segs, region: us-east-1, sse: {type: kms, key_id: "arn:aws:kms:us-east-1:1:key/a"}}
      backup:
        enabled: true
        store: {type: gcs, gcs: {bucket: bk, auth: none, sse: {type: kms, key_id: "projects/p/k"}}}
      claim_check:
        stores:
          - {type: s3, s3: {bucket: c1, region: us-east-1, sse: {type: aes256}}}
          - {type: local}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    config = Config.load!(path: path, env: %{}).config

    assert {Ankusa.Gateway.BlobStore.S3, s3} = config.storage.blob_store
    assert s3[:sse] == %{type: :kms, key_id: "arn:aws:kms:us-east-1:1:key/a"}

    assert {Ankusa.Gateway.BlobStore.GCS, gcs} = config.backup.blob_store
    assert gcs[:sse] == %{type: :kms, key_id: "projects/p/k"}

    assert [{Ankusa.Gateway.BlobStore.S3, claims}, {Ankusa.BlobStore.LocalFS, []}] =
             config.claim_check.blob_stores

    assert claims[:sse] == %{type: :aes256}
  end

  test "sse mistakes fail the load, naming the key" do
    demo = "\nsources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    for {yaml, message} <- [
          {"storage: {type: s3, s3: {bucket: b, region: r, sse: {type: rot13}}}",
           ~s(storage.s3.sse.type: unknown value "rot13"; expected one of)},
          {"storage: {type: s3, s3: {bucket: b, region: r, sse: {key_id: k}}}",
           ~s(storage.s3.sse: missing required key "type")},
          {"storage: {type: s3, s3: {bucket: b, region: r, sse: {type: kms, kms: k}}}",
           ~s(storage.s3.sse: unknown key "kms")},
          {"storage: {type: gcs, gcs: {bucket: b, auth: none, sse: {type: kms}}}",
           "storage.blob_store: sse type :kms needs a key_id on gcs"},
          {"storage: {type: s3, s3: {bucket: b, region: r, sse: {type: aes256, key_id: k}}}",
           "storage.blob_store: sse key_id is only for type :kms"},
          {"backup: {enabled: true, store: {type: gcs, gcs: {bucket: b, auth: none, sse: {type: kms}}}}",
           "backup.blob_store: sse type :kms needs a key_id on gcs"}
        ] do
      path = tmp_config(yaml <> demo)
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ message
    end
  end

  test "log.banner is on by default, the file or ANKUSA_BANNER turns it off, a non-boolean is named" do
    demo = "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    banner = fn yaml, env -> Config.load!(path: tmp_config(yaml), env: env).banner end

    assert banner.(demo, %{}) == true
    assert banner.(demo, %{"ANKUSA_BANNER" => "false"}) == false
    assert banner.("log: {banner: false}\n" <> demo, %{}) == false

    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: tmp_config("log: {banner: maybe}\n"), env: %{})
      end

    assert error.message == ~s(log.banner: expected a boolean, got "maybe")
  end

  test "log.format is text by default, the file or ANKUSA_LOG_FORMAT picks json, anything else is named" do
    demo = "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    log = fn yaml, env -> Config.load!(path: tmp_config(yaml), env: env).log end

    assert log.(demo, %{}) == %{format: :text, level: :info}

    assert log.("log: {format: json, level: warning}\n" <> demo, %{}) ==
             %{format: :json, level: :warning}

    assert log.(demo, %{"ANKUSA_LOG_FORMAT" => "json"}).format == :json
    assert log.("log: {format: json}\n" <> demo, %{"ANKUSA_LOG_FORMAT" => "text"}).format == :text
    assert log.(demo, %{"ANKUSA_LOG_LEVEL" => "error"}).level == :error

    reference = Config.load!(path: "config-examples/reference.yml", env: @fixture_env).log
    assert reference == %{format: :text, level: :info}

    for {yaml, env} <- [{"log: {format: xml}\n", %{}}, {demo, %{"ANKUSA_LOG_FORMAT" => "xml"}}] do
      error = assert_raise ConfigError, fn -> log.(yaml, env) end
      assert error.message == ~s(log.format: unknown value "xml"; expected one of text, json)
    end
  end

  # ── env overrides ───────────────────────────────────────────────────────────

  test "ANKUSA_HTTP_PORT beats PORT beats the file" do
    path =
      tmp_config(
        "http: {port: 5000}\nsources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"
      )

    assert Config.load!(path: path, env: %{}).config.port == 5000
    assert Config.load!(path: path, env: %{"PORT" => "6000"}).config.port == 6000

    assert Config.load!(path: path, env: %{"PORT" => "6000", "ANKUSA_HTTP_PORT" => "7000"}).config.port ==
             7000
  end

  test "an env override fills a section the file left empty" do
    path = tmp_config("http:\n  # port: 4000\n")

    assert Config.load!(path: path, env: %{"PORT" => "6000"}).config.port == 6000
  end

  test "the env override table wins, and is coerced from strings" do
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

    config =
      Config.load!(
        path: path,
        env: %{
          "ANKUSA_ROLES" => "edge,dispatch",
          "ANKUSA_DATA_DIR" => "/data",
          "ANKUSA_ADMIN_PORT" => "9000",
          "ANKUSA_WAL_TYPE" => "disk"
        }
      ).config

    assert config.roles == [:edge, :dispatch]
    assert config.data_dir == "/data"
    assert config.admin.port == 9000
    assert config.wal == :disk
  end

  test "ANKUSA_ADMIN_IP and ANKUSA_CLAIM_CHECK_IP set the listener addresses" do
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

    assert Config.load!(path: path, env: %{}).config.admin.ip == "127.0.0.1"

    # Off loopback the admin API and the gateway must authenticate, so each
    # address comes with a token.
    loaded =
      Config.load!(
        path: path,
        env: %{
          "ANKUSA_ROLES" => "edge,dispatch,storage,claim_check",
          "ANKUSA_ADMIN_IP" => "0.0.0.0",
          "ANKUSA_ADMIN_TOKEN" => "operator-token",
          "ANKUSA_CLAIM_CHECK_IP" => "::",
          "ANKUSA_CLAIM_CHECK_TOKEN" => "worker-token"
        }
      )

    assert loaded.config.admin.ip == "0.0.0.0"
    assert loaded.gateway.ip == "::"
  end

  test "ANKUSA_ADMIN_IP off loopback without authentication fails the load, naming admin.auth" do
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n")

    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: path, env: %{"ANKUSA_ADMIN_IP" => "0.0.0.0"})
      end

    assert error.message =~
             "admin.auth.mode is :none but admin.ip (0.0.0.0) is not a loopback address"

    # The explicit opt-out for a deployment authenticated in front of the port.
    open =
      tmp_config("""
      admin: {auth: {mode: none, allow_insecure: true}}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    assert Config.load!(path: open, env: %{"ANKUSA_ADMIN_IP" => "0.0.0.0"}).config.admin.auth.allow_insecure
  end

  test "a listener ip that is not an address fails load! naming the key" do
    path =
      tmp_config("""
      admin: {ip: nope}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "admin.ip"
  end

  describe "config_version" do
    @minimal "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    defp load_versioned(value),
      do: Config.load!(path: tmp_config("config_version: #{value}\n" <> @minimal), env: %{})

    test "a file without the key is version 1, migrated to 3, and so is one that says 1 or 2" do
      assert %{doc: %{"config_version" => 3}} = Config.load!(path: tmp_config(@minimal), env: %{})
      assert %{doc: %{"config_version" => 3}} = load_versioned(1)
      assert %{doc: %{"config_version" => 3}} = load_versioned(2)
      assert %{doc: %{"config_version" => 3}} = load_versioned(3)
    end

    test "a version this image does not read is refused, naming the key" do
      error = assert_raise ConfigError, fn -> load_versioned(4) end
      assert error.message =~ "config_version: 4 is newer than this image reads (up to 3)"

      for bad <- ["0", "-1", "1.5", "\"1\"", "true", "[1]"] do
        error = assert_raise ConfigError, fn -> load_versioned(bad) end
        assert error.message =~ "config_version: expected a positive integer"
      end
    end

    test "migrate!/3 runs every step from the file's version up to the current one" do
      migrations = %{
        1 => &Map.put(&1, "step1", true),
        2 => &Map.put(&1, "step2", true)
      }

      assert Config.migrate!(%{"config_version" => 1}, 3, migrations) ==
               %{"config_version" => 3, "step1" => true, "step2" => true}

      # no key is version 1
      assert Config.migrate!(%{}, 3, migrations) ==
               %{"config_version" => 3, "step1" => true, "step2" => true}

      # a file already at version 2 only needs the last step
      assert Config.migrate!(%{"config_version" => 2}, 3, migrations) ==
               %{"config_version" => 3, "step2" => true}

      # the current version is left as it is
      assert Config.migrate!(%{"config_version" => 3, "a" => 1}, 3, migrations) ==
               %{"config_version" => 3, "a" => 1}

      assert_raise ConfigError, ~r/no migration from version 2 to 3/, fn ->
        Config.migrate!(%{}, 3, %{1 => & &1})
      end
    end
  end

  describe "the sink options of config_version 3" do
    @sources """
    sources:
      demo:
        verify: {type: none}
        sinks: [%SINK%]
    """

    defp load_sink(sink, version) do
      yaml = "config_version: #{version}\n" <> String.replace(@sources, "%SINK%", sink)
      config = Config.load!(path: tmp_config(yaml), env: %{}).config
      {Ankusa.SourceStore.Static, store} = config.source_store
      store[:sources]["demo"] |> Keyword.fetch!(:sinks) |> hd()
    end

    test "a file of config_version 3 refuses the old names" do
      error =
        assert_raise ConfigError, fn ->
          load_sink(
            "{type: nats, servers: \"n:4222\", subject: s, publish_timeout_ms: 1}",
            3
          )
        end

      assert error.message =~ ~s(unknown key "publish_timeout_ms")
    end

    test "a file of an older version has them renamed" do
      assert {Ankusa.Sink.NATS, nats} =
               load_sink(
                 "{type: nats, servers: \"n:4222\", subject: s, publish_timeout_ms: 7}",
                 2
               )

      assert nats[:timeout_ms] == 7
      refute Keyword.has_key?(nats, :publish_timeout_ms)

      assert {Ankusa.Sink.Kafka, kafka} =
               load_sink(
                 "{type: kafka, brokers: [\"b:9092\"], topic: t, ssl: true, max_record_bytes: 5000}",
                 1
               )

      assert kafka[:tls] == true
      assert kafka[:max_message_bytes] == 5000
    end

    test "the kafka and rabbitmq sinks take timeout_ms, every network sink the same three names" do
      assert {Ankusa.Sink.Kafka, kafka} =
               load_sink(
                 "{type: kafka, brokers: [\"b:9092\"], topic: t, timeout_ms: 750, tls: true, max_message_bytes: 9}",
                 3
               )

      assert {kafka[:timeout_ms], kafka[:tls], kafka[:max_message_bytes]} == {750, true, 9}

      assert {Ankusa.Sink.RabbitMQ, rabbit} =
               load_sink("{type: rabbitmq, exchange: x, timeout_ms: 750}", 3)

      assert rabbit[:timeout_ms] == 750
    end

    test "a spec read from a store or an API call has its sink options renamed" do
      spec = %{
        "verify" => %{"type" => "none"},
        "sinks" => [
          %{
            "type" => "redis",
            "url" => "redis://r",
            "channel" => "c",
            "publish_timeout_ms" => 300
          }
        ]
      }

      opts = Config.source_from_map!("s", spec)
      assert [{Ankusa.Sink.Redis, redis}] = Keyword.fetch!(opts, :sinks)
      assert redis[:timeout_ms] == 300
    end
  end

  describe "listener hardening and TLS" do
    @tls_dir Path.expand("../../../ankusa/test/fixtures/tls", __DIR__)
    @sources "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    test "the listener, metrics and TLS sections load into core's config" do
      path =
        tmp_config("""
        listener:
          max_connections: 5000
          num_acceptors: 16
          read_timeout_ms: 5000
          body_read_timeout_ms: 8000
          request_deadline_ms: 20000
          max_requests_per_connection: 500
          max_header_count: 32
          max_header_length: 8192
          http2: true
          tls:
            certfile: #{@tls_dir}/server.pem
            keyfile: #{@tls_dir}/server-key.pem
            cacertfile: #{@tls_dir}/ca.pem
            verify: verify_peer
            versions: [tlsv1.3]
            ciphers: [TLS_AES_256_GCM_SHA384]
        admin:
          tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem}
        gateway:
          tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem}
        routes:
          admin:
            tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem}
        metrics:
          enabled: true
          port: 9100
          ip: 0.0.0.0
          tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem}
          detail: source
          max_series_per_metric: 100
        #{@sources}
        """)

      loaded = Config.load!(path: path, env: %{"ANKUSA_ROLES" => "edge,claim_check"})
      config = loaded.config

      assert %{
               max_connections: 5000,
               num_acceptors: 16,
               read_timeout_ms: 5000,
               body_read_timeout_ms: 8000,
               request_deadline_ms: 20_000,
               max_requests_per_connection: 500,
               max_header_count: 32,
               max_header_length: 8192,
               http2: true,
               tls: %{
                 verify: :verify_peer,
                 versions: [:"tlsv1.3"],
                 ciphers: ["TLS_AES_256_GCM_SHA384"],
                 cacertfile: cacertfile
               }
             } = config.listener

      assert cacertfile == Path.join(@tls_dir, "ca.pem")

      for tls <- [
            config.admin.tls,
            loaded.gateway.tls,
            config.routes.admin.tls,
            config.metrics.tls
          ] do
        assert %{verify: :verify_none, versions: [:"tlsv1.2", :"tlsv1.3"]} = tls
      end

      # The gateway's series join the node's scrape.
      assert %{
               enabled: true,
               port: 9100,
               ip: "0.0.0.0",
               detail: :source,
               max_series_per_metric: 100,
               extra: [Ankusa.Gateway.Metrics]
             } = config.metrics
    end

    test "without the sections the hardened defaults apply and nothing is TLS" do
      config = Config.load!(path: tmp_config(@sources), env: %{}).config

      assert config.listener.read_timeout_ms == 10_000
      assert config.listener.http2 == false
      assert config.listener.tls == nil

      assert config.metrics == %{
               enabled: false,
               port: 4004,
               ip: "127.0.0.1",
               tls: nil,
               detail: :tenant,
               max_series_per_metric: 5_000,
               extra: []
             }
    end

    test "ANKUSA_METRICS_* turn the metrics listener on and move it" do
      path = tmp_config(@sources)

      config =
        Config.load!(
          path: path,
          env: %{
            "ANKUSA_METRICS_ENABLED" => "true",
            "ANKUSA_METRICS_PORT" => "9200",
            "ANKUSA_METRICS_IP" => "0.0.0.0"
          }
        ).config

      assert %{enabled: true, port: 9200, ip: "0.0.0.0"} = config.metrics
    end

    test "a bad listener or TLS key fails load! naming it" do
      tls = "certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem"

      for {yaml, message} <- [
            {"listener: {timeout: 1}", ~s(listener: unknown key "timeout")},
            {"listener: {tls: {#{tls}, password: x}}", ~s(listener.tls: unknown key "password")},
            {"listener: {tls: {#{tls}, verify: maybe}}",
             ~s(listener.tls.verify: unknown value "maybe")},
            {"listener: {tls: {#{tls}, versions: [ssl3]}}",
             ~s(listener.tls.versions: unknown value "ssl3")},
            {"listener: {read_timeout_ms: fast}",
             "listener.read_timeout_ms: expected an integer"},
            {"listener: {http2: sure}", "listener.http2: expected a boolean"},
            {"metrics: {port: nope}", "metrics.port: expected an integer"},
            {"metrics: {detail: everything}", ~s(metrics.detail: unknown value "everything")},
            {"metrics: {max_series_per_metric: lots}",
             "metrics.max_series_per_metric: expected an integer"},
            {"admin: {tls: {#{tls}, verify: nope}}", ~s(admin.tls.verify: unknown value "nope")}
          ] do
        path = tmp_config("#{yaml}\n#{@sources}")
        error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
        assert error.message =~ message, "#{yaml}: #{error.message}"
      end
    end

    test "core's TLS checks run at load, so check-config catches them" do
      tls = "certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem"

      for {yaml, message} <- [
            {"listener: {tls: {#{tls}, verify: verify_peer}}",
             "listener.tls.cacertfile is required with listener.tls.verify: :verify_peer"},
            {"admin: {tls: {certfile: #{@tls_dir}/server.pem}}",
             "admin.tls.keyfile is required when admin.tls is set"},
            {"gateway: {tls: {certfile: /nope.pem, keyfile: /nope-key.pem}}",
             "gateway.tls.certfile must be a readable file"},
            {"listener: {max_connections: 0}",
             "listener.max_connections must be a positive integer, got 0"},
            {"metrics: {max_series_per_metric: 0}",
             "metrics.max_series_per_metric must be a positive integer, got 0"}
          ] do
        path = tmp_config("#{yaml}\n#{@sources}")
        error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
        assert error.message =~ message, "#{yaml}: #{error.message}"
      end
    end
  end

  describe "control-plane auth" do
    @tls_dir Path.expand("../../../ankusa/test/fixtures/tls", __DIR__)
    @sources "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"
    @every_scope Ankusa.Principal.scopes()

    defp load_auth(yaml, env \\ %{}),
      do: Config.load!(path: tmp_config(yaml <> "\n" <> @sources), env: env).config

    defp load_error(yaml, env \\ %{}) do
      error = assert_raise ConfigError, fn -> load_auth(yaml, env) end
      error.message
    end

    test "tokens are hashed at load: the plaintext never reaches core's config" do
      config =
        load_auth("""
        admin:
          auth:
            mode: token
            tokens:
              - {id: ci, token: "ci-secret-token", scopes: [dlq:read, "tenant:acme"]}
              - id: pre-hashed
                sha256: #{Ankusa.Admin.Auth.Token.hash("other-secret")}
                scopes: "config:read, metrics:read"
        """)

      assert [
               %{id: "ci", sha256: hash, scopes: ["dlq:read", "tenant:acme"]},
               %{id: "pre-hashed", scopes: ["config:read", "metrics:read"]}
             ] = config.admin.auth.tokens

      assert hash == Ankusa.Admin.Auth.Token.hash("ci-secret-token")
      refute inspect(config) =~ "ci-secret-token"
    end

    test "token mistakes are named" do
      for {entry, message} <- [
            {"{id: ci, scopes: [dlq:read]}", "admin.auth.tokens[0]: needs token or sha256"},
            {"{id: ci, token: x, sha256: abc, scopes: [dlq:read]}",
             "admin.auth.tokens[0]: token and sha256 are alternatives"},
            {"{id: ci, token: \"\", scopes: [dlq:read]}",
             "admin.auth.tokens[0].token: must not be empty"},
            {"{token: x, scopes: [dlq:read]}",
             ~s(admin.auth.tokens[0]: missing required key "id")},
            {"{id: ci, token: x}", ~s(admin.auth.tokens[0]: missing required key "scopes")},
            {"{id: ci, token: x, scopes: [dlq:read], extra: 1}",
             ~s(admin.auth.tokens[0]: unknown key "extra")},
            {"{id: ci, token: x, scopes: [dlq:read, admin:all]}",
             ~s(has unknown scopes ["admin:all"])}
          ] do
        assert load_error("admin: {auth: {mode: token, tokens: [#{entry}]}}") =~ message
      end
    end

    test "jwt and mtls blocks land in core's config, and a version-1 claim_check.auth in the gateway's" do
      loaded =
        Config.load!(
          path:
            tmp_config("""
            admin:
              tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem, cacertfile: #{@tls_dir}/ca.pem, verify: verify_peer}
              auth:
                mode: mtls
                mtls:
                  subject_map:
                    "cn:ops-laptop": [dlq:read, "tenant:*"]
                    "uri:spiffe://prod/ops": metrics:read
            claim_check:
              auth:
                mode: jwt
                jwt:
                  issuer: https://login.example.com/
                  audience: [ankusa-claims, ankusa]
                  jwks_url: https://login.example.com/jwks.json
                  refresh_ms: 60000
                  leeway_s: 5
                  scope_claim: scp
            #{@sources}
            """),
          env: %{"ANKUSA_ROLES" => "edge,claim_check"}
        )

      config = loaded.config

      assert config.admin.auth.mtls.subject_map == %{
               "cn:ops-laptop" => ["dlq:read", "tenant:*"],
               "uri:spiffe://prod/ops" => ["metrics:read"]
             }

      assert [
               %{
                 type: :jwt,
                 config: %{
                   issuer: "https://login.example.com/",
                   audience: ["ankusa-claims", "ankusa"],
                   jwks_url: "https://login.example.com/jwks.json",
                   refresh_ms: 60_000,
                   min_refresh_ms: 10_000,
                   leeway_s: 5,
                   scope_claim: "scp"
                 }
               }
             ] = loaded.gateway.auth.authenticators
    end

    test "core's rules run at load: mtls needs verify_peer, jwt needs a key source" do
      assert load_error(
               "admin: {auth: {mode: mtls, mtls: {subject_map: {\"cn:a\": [dlq:read]}}}}"
             ) =~
               "admin.auth.mode: :mtls needs admin.tls with verify: :verify_peer"

      assert load_error("admin: {auth: {mode: jwt, jwt: {issuer: i, audience: a}}}") =~
               "needs admin.auth.jwt.jwks_url or admin.auth.jwt.keys"

      assert load_error("admin: {auth: {mode: basic}}") =~
               ~s(admin.auth.mode: unknown value "basic")

      assert load_error("admin: {auth: {tokns: []}}") =~ ~s(admin.auth: unknown key "tokns")

      assert load_error(
               "gateway: {auth: {authenticators: [{type: jwt, issuer: i, audience: a, secret: x}]}}"
             ) =~ ~s(gateway.auth.authenticators[0]: unknown key "secret")
    end

    test "ANKUSA_ADMIN_TOKEN gives the admin API one token holding every scope and every tenant" do
      config = load_auth("", %{"ANKUSA_ADMIN_TOKEN" => "env-operator-token"})

      assert %{mode: :token, tokens: [%{id: "ANKUSA_ADMIN_TOKEN", sha256: hash, scopes: scopes}]} =
               config.admin.auth

      assert hash == Ankusa.Admin.Auth.Token.hash("env-operator-token")
      assert scopes == @every_scope ++ ["tenant:*"]
      refute inspect(config) =~ "env-operator-token"
    end

    test "the env tokens replace the file's auth block, one per control plane" do
      loaded =
        Config.load!(
          path:
            tmp_config("""
            admin:
              auth: {mode: none}
            #{@sources}
            """),
          env: %{
            "ANKUSA_ROLES" => "edge,claim_check",
            "ANKUSA_ADMIN_TOKEN" => "a",
            "ANKUSA_ROUTES_ADMIN_TOKEN" => "r",
            "ANKUSA_CLAIM_CHECK_TOKEN" => "c"
          }
        )

      config = loaded.config
      assert [%{id: "ANKUSA_ADMIN_TOKEN"}] = config.admin.auth.tokens

      assert [
               %{
                 id: "ANKUSA_ROUTES_ADMIN_TOKEN",
                 scopes: ["routes:read", "routes:write", "tenant:*"]
               }
             ] =
               config.routes.admin.auth.tokens

      assert [%{type: :token, config: %{tokens: [token]}}] = loaded.gateway.auth.authenticators
      assert %{id: "ANKUSA_CLAIM_CHECK_TOKEN", scopes: ["claims:read", "tenant:*"]} = token
      assert token.sha256 == Ankusa.Admin.Auth.Token.hash("c")
    end

    test "ANKUSA_CLAIM_CHECK_TOKEN replaces the authenticators and keeps the rest of gateway.auth" do
      loaded =
        Config.load!(
          path:
            tmp_config("""
            config_version: 2
            node: {roles: [claim_check]}
            gateway:
              ip: 0.0.0.0
              auth:
                allow_insecure: true
                authenticators:
                  - {type: token, tokens: [{id: file, token: from-the-file}]}
            """),
          env: %{"ANKUSA_CLAIM_CHECK_TOKEN" => "from-env"}
        )

      assert loaded.gateway.auth.allow_insecure

      assert [%{config: %{tokens: [%{id: "ANKUSA_CLAIM_CHECK_TOKEN"}]}}] =
               loaded.gateway.auth.authenticators

      assert load_error("", %{"ANKUSA_CLAIM_CHECK_TOKEN" => ""}) =~
               "ANKUSA_CLAIM_CHECK_TOKEN is set but empty"
    end

    test "an empty token variable is an error, not a way to switch authentication off" do
      assert load_error("", %{"ANKUSA_ADMIN_TOKEN" => ""}) =~
               "ANKUSA_ADMIN_TOKEN is set but empty"
    end
  end

  # ── the gateway (config_version 2) ──────────────────────────────────────────

  describe "the gateway" do
    @token Ankusa.Admin.Auth.Token.hash("worker-token")

    test "a version-1 claim_check listener is migrated to gateway:" do
      loaded =
        Config.load!(
          path:
            tmp_config("""
            node: {roles: [claim_check]}
            claim_check:
              port: 4100
              ip: 0.0.0.0
              max_concurrent_reads: 7
              integrity_check: "off"
              auth:
                mode: token
                tokens: [{id: worker, sha256: #{@token}, scopes: [claims:read, "tenant:*"]}]
              read_cache_bytes: 0
            """),
          env: %{}
        )

      assert %Ankusa.Gateway.Config{
               port: 4100,
               ip: "0.0.0.0",
               max_concurrent_requests: 7,
               claims: %{integrity_check: :off},
               auth: %{authenticators: [%{type: :token, config: %{tokens: [%{id: "worker"}]}}]}
             } = loaded.gateway

      # what stays in core stays
      assert loaded.config.claim_check.read_cache_bytes == 0
      assert loaded.doc["config_version"] == 3
      refute Map.has_key?(loaded.doc["claim_check"], "port")
    end

    test "migration: mode none is an empty chain, allow_insecure is kept, jwt and mtls carry their block" do
      migrate = fn auth ->
        Document.migrate_gateway_keys(%{"claim_check" => %{"auth" => auth}})
      end

      assert %{"gateway" => %{"auth" => %{"authenticators" => [], "allow_insecure" => true}}} =
               migrate.(%{"mode" => "none", "allow_insecure" => true})

      assert %{"gateway" => %{"auth" => %{"authenticators" => []}}} = migrate.(%{})

      assert %{
               "gateway" => %{
                 "auth" => %{"authenticators" => [%{"type" => "jwt", "issuer" => "i"}]}
               }
             } =
               migrate.(%{"mode" => "jwt", "jwt" => %{"issuer" => "i"}})

      assert %{"gateway" => %{"auth" => %{"authenticators" => [%{"type" => "mtls"}]}}} =
               migrate.(%{"mode" => "mtls", "mtls" => %{"subject_map" => %{}}})

      # A file with no moved key is left alone.
      assert Document.migrate_gateway_keys(%{"claim_check" => %{"retention_days" => 3}}) ==
               %{"claim_check" => %{"retention_days" => 3}}
    end

    test "migration: a target already set, or a templated mode, is refused" do
      error =
        assert_raise ConfigError, fn ->
          Document.migrate_gateway_keys(%{
            "claim_check" => %{"port" => 1},
            "gateway" => %{"port" => 2}
          })
        end

      assert error.message == "claim_check.port and gateway.port are both set"

      error =
        assert_raise ConfigError, fn ->
          Document.migrate_gateway_keys(%{
            "claim_check" => %{"integrity_check" => "off"},
            "gateway" => %{"claims" => %{"integrity_check" => "manifest"}}
          })
        end

      assert error.message ==
               "claim_check.integrity_check and gateway.claims.integrity_check are both set"

      error =
        assert_raise ConfigError, fn ->
          Document.migrate_gateway_keys(%{"claim_check" => %{"auth" => %{"mode" => "${MODE}"}}})
        end

      assert error.message =~ "claim_check.auth.mode: a templated mode cannot be migrated"
    end

    test "a version-2 file that still names a moved claim_check key says where it went" do
      for {key, target} <- [
            {"port", "gateway.port"},
            {"ip", "gateway.ip"},
            {"auth", "gateway.auth"},
            {"max_concurrent_reads", "gateway.max_concurrent_requests"},
            {"integrity_check", "gateway.claims.integrity_check"}
          ] do
        path =
          tmp_config("""
          config_version: 2
          claim_check: {#{key}: null}
          sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
          """)

        error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
        assert error.message == "claim_check.#{key}: moved to #{target} (config_version 2)"
      end
    end

    test "node.roles: [claim_check] alone is a role-less core and a gateway, under any wal" do
      for wal <- ["", "wal: {type: none}\n"] do
        loaded =
          Config.load!(
            path: tmp_config("config_version: 2\nnode: {roles: [claim_check]}\n" <> wal),
            env: %{}
          )

        assert loaded.config.roles == []
        assert %Ankusa.Gateway.Config{port: 4001, instance: :default} = loaded.gateway
        assert loaded.config.metrics.extra == [Ankusa.Gateway.Metrics]

        # The gateway reads claims through the instance's engine, over the
        # node's store, and its series join the node's scrape rather than a
        # listener of its own.
        assert loaded.gateway.claim_check == :external
        assert loaded.config.claim_check.blob_stores == nil
        assert loaded.config.storage.blob_store == {Ankusa.BlobStore.LocalFS, []}

        refute loaded.gateway.metrics.enabled
      end
    end

    test "[claim_check, dispatch] under wal: none keeps booting, as a role-less core" do
      loaded =
        Config.load!(
          path:
            tmp_config("""
            node: {roles: [claim_check, dispatch]}
            wal: {type: none}
            """),
          env: %{}
        )

      assert loaded.config.roles == []
      assert loaded.gateway != nil
    end

    test "without the role there is no gateway, but its section is still checked" do
      loaded = Config.load!(path: tmp_config("gateway: {ip: 0.0.0.0}\n"), env: %{})
      assert loaded.gateway == nil
      assert loaded.config.metrics.extra == []

      error =
        assert_raise ConfigError, fn ->
          Config.load!(path: tmp_config("gateway: {port: 70000}\n"), env: %{})
        end

      assert error.message == "gateway.port must be an integer from 0 to 65535, got 70000"
    end

    test "an exposed gateway with an empty chain is refused when the node runs it" do
      error =
        assert_raise ConfigError, fn ->
          Config.load!(
            path:
              tmp_config(
                "config_version: 2\nnode: {roles: [claim_check]}\ngateway: {ip: 0.0.0.0}\n"
              ),
            env: %{}
          )
        end

      assert error.message =~ "gateway.auth.authenticators is empty but gateway.ip (0.0.0.0)"
    end

    test "authenticators of every type load; a plaintext token is hashed" do
      loaded =
        Config.load!(
          path:
            tmp_config("""
            config_version: 2
            node: {roles: [claim_check]}
            gateway:
              tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem, cacertfile: #{@tls_dir}/ca.pem, verify: verify_peer}
              auth:
                authenticators:
                  - type: mtls
                    subject_map:
                      "cn:a": [claims:read]
                      "cn:b": {scopes: [claims:read], groups: [ops]}
                  - type: token
                    name: workers
                    tokens:
                      - {id: w, token: worker-token, groups: [workers], claims: {team: x}}
                  - type: jwt
                    issuer: https://login.example.com/
                    audience: ankusa
                    jwks_url: https://login.example.com/jwks.json
                    groups_claim: roles
                    subject_prefix: "okta|"
              claims: {enabled: false}
            """),
          env: %{}
        )

      assert [mtls, token, jwt] = loaded.gateway.auth.authenticators
      assert mtls.config.subject_map["cn:b"] == %{scopes: ["claims:read"], groups: ["ops"]}

      assert %{
               name: "workers",
               config: %{tokens: [%{id: "w", sha256: @token, groups: ["workers"]}]}
             } =
               token

      assert %{groups_claim: "roles", subject_prefix: "okta|"} = jwt.config
      refute loaded.gateway.claims.enabled
      refute inspect(loaded) =~ "worker-token"
    end

    test "a gateway mistake is named" do
      for {yaml, message} <- [
            {"gateway: {nope: 1}", ~s(gateway: unknown key "nope")},
            {"gateway: {auth: {authenticators: [{type: basic}]}}",
             ~s(gateway.auth.authenticators[0].type: unknown value "basic")},
            {"gateway: {auth: {authenticators: [{type: token, tokens: [{id: a}]}]}}",
             "gateway.auth.authenticators[0].tokens[0]: needs token or sha256"},
            {"gateway: {claims: {policy: nope}}",
             ~s(gateway.claims.policy must name a policy of gateway.authz.policies, got "nope")}
          ] do
        path = tmp_config("config_version: 2\n" <> yaml <> "\n")
        error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
        assert error.message =~ message, "#{yaml}: #{error.message}"
      end
    end
  end

  # ── wal.type: none ──────────────────────────────────────────────────────────

  test "wal: {type: none} keeps only the roles that do not read the log" do
    path =
      tmp_config("""
      node: {roles: [edge, dispatch, storage]}
      wal: {type: none}
      sources:
        demo:
          verify: {type: none}
          sinks: [{type: rabbitmq, url: "amqp://guest:guest@rabbitmq:5672", exchange: ankusa.hooks}]
      """)

    config = Config.load!(path: path, env: %{}).config
    assert config.wal == :none
    assert config.roles == [:edge]
  end

  test "ANKUSA_WAL_TYPE=none reaches the same config key" do
    path =
      tmp_config("""
      sources:
        demo:
          verify: {type: none}
          sinks: [{type: http, url: "https://sink.invalid/hooks", allow_unsigned: true}]
      """)

    config = Config.load!(path: path, env: %{"ANKUSA_WAL_TYPE" => "none"}).config
    assert config.wal == :none
    assert config.roles == [:edge]
  end

  test "wal: {type: none} rejects a source whose only sink keeps nothing" do
    path =
      tmp_config("""
      wal: {type: none}
      sources:
        demo:
          verify: {type: none}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(source "demo")
    assert error.message =~ "wal.type: disk"
  end

  test "wal: {type: none} rejects a source whose only sink is Redis pub/sub" do
    path =
      tmp_config("""
      wal: {type: none}
      sources:
        demo:
          verify: {type: none}
          sinks: [{type: redis, url: "redis://redis:6379", channel: "ankusa.hooks"}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(source "demo")
    assert error.message =~ "wal.type: disk"
  end

  # The check is "at least one durable sink", not "all of them" — but every sink
  # still has to confirm for a request to be acked. See delivery.md#direct-mode.
  test "wal: {type: none} accepts a Redis sink next to a durable one" do
    path =
      tmp_config("""
      wal: {type: none}
      sources:
        demo:
          verify: {type: none}
          sinks:
            - {type: rabbitmq, url: "amqp://guest:guest@rabbitmq:5672", exchange: ankusa.hooks}
            - {type: redis, url: "redis://redis:6379", channel: "ankusa.hooks"}
      """)

    config = Config.load!(path: path, env: %{}).config
    assert config.wal == :none
  end

  test "an unknown wal.type lists disk, none and dual" do
    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: tmp_config("wal: {type: memory}\n"), env: %{})
      end

    assert error.message =~ ~s(wal.type: unknown value "memory")
    assert error.message =~ "disk, none, dual"
  end

  # ── wal.type: dual (the intake log, ADR 0002) ───────────────────────────────

  @dual """
  wal: {type: dual}
  backup:
    enabled: true
    max_age_ms: 300000
    store: {type: s3, s3: {bucket: b, region: r}}
  intake:
    type: kafka
    node_id: ankusa-a
    fleet: eu
    kafka:
      brokers: ["kafka-1:9092", "kafka-2:9092"]
      ssl: true
      sasl: {mechanism: scram_sha_512, username: ankusa, password: kafka-leak}
    publish_timeout_ms: 1500
    reconcile_deadline_ms: 10000
    breaker_failures: 5
    probe_ms: 500
    retry_after_s: 3
    offset_flush_ms: 250
    pending: {max_records: 1000, max_bytes: 1048576}
    max_record_bytes: 20000000
    recover_on_boot: false
    verify_topic: false
  sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
  """

  test "wal: {type: dual} and the intake keys land in core's config" do
    config = Config.load!(path: tmp_config(@dual), env: %{}).config

    assert config.wal == :dual
    assert Ankusa.Queue.label(config.wal) == "dual"
    assert config.roles == [:edge, :dispatch, :storage]

    assert %{
             type: :kafka,
             node_id: "ankusa-a",
             fleet: "eu",
             topic: nil,
             publish_timeout_ms: 1_500,
             reconcile_deadline_ms: 10_000,
             breaker_failures: 5,
             probe_ms: 500,
             retry_after_s: 3,
             offset_flush_ms: 250,
             pending: %{max_records: 1_000, max_bytes: 1_048_576},
             max_record_bytes: 20_000_000,
             recover_on_boot: false,
             verify_topic: false
           } = config.intake

    assert config.intake.options[:brokers] == ["kafka-1:9092", "kafka-2:9092"]
    assert config.intake.options[:tls] == true
    assert {:scram_sha_512, "ankusa", "kafka-leak"} = config.intake.options[:sasl]
    assert Ankusa.Intake.topic(config) == "ankusa.intake.eu"
    assert Ankusa.Intake.module(config) == Ankusa.Intake.Kafka
  end

  test "ANKUSA_WAL_TYPE=dual and ANKUSA_INTAKE_NODE_ID reach the same keys" do
    yaml = """
    backup: {enabled: true, max_age_ms: 300000, store: {type: s3, s3: {bucket: b, region: r}}}
    intake: {type: kafka, kafka: {brokers: ["k:9092"]}}
    sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
    """

    env = %{"ANKUSA_WAL_TYPE" => "dual", "ANKUSA_INTAKE_NODE_ID" => "pod-7"}
    config = Config.load!(path: tmp_config(yaml), env: env).config
    assert config.wal == :dual
    assert config.intake.node_id == "pod-7"

    # the node id alone is a complete `intake` block's identity, the rest is the file's
    only_env = "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    assert Config.load!(path: tmp_config(only_env), env: %{"ANKUSA_INTAKE_NODE_ID" => "x"}).config.intake.node_id ==
             "x"
  end

  test "the intake log's credentials never reach the printed config" do
    printed = print_config(tmp_config(@dual))
    refute printed =~ "kafka-leak"
    assert printed =~ "ankusa-a"
  end

  test "wal: {type: dual} refuses what ADR 0002 requires" do
    sources = "sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}\n"

    backup =
      "backup: {enabled: true, max_age_ms: 300000, store: {type: s3, s3: {bucket: b, region: r}}}\n"

    kafka = "intake: {type: kafka, node_id: a, kafka: {brokers: [\"k:9092\"]}"

    refuse = fn yaml, message ->
      error = assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml), env: %{}) end
      assert error.message =~ message
    end

    refuse.("wal: {type: dual}\n" <> backup <> sources, "wal: :dual needs intake.type")

    refuse.(
      "wal: {type: dual}\n" <> backup <> "intake: {type: kafka}\n" <> sources,
      "needs intake.node_id"
    )

    refuse.(
      "wal: {type: dual}\n" <> kafka <> "}\n" <> sources,
      "needs backup.enabled and backup.max_age_ms"
    )

    refuse.(
      "wal: {type: dual}\n" <> backup <> kafka <> ", publish_timeout_ms: 20000}\n" <> sources,
      "intake.publish_timeout_ms"
    )

    refuse.(
      "wal: {type: dual}\n" <> backup <> kafka <> ", max_record_bytes: 1000}\n" <> sources,
      "intake.max_record_bytes"
    )

    refuse.(
      "wal: {type: dual}\n" <>
        backup <>
        "dedupe: {scope: fleet}\nfleet: {pending_ttl_ms: 5000, store: {url: \"redis://r\"}}\n" <>
        kafka <> "}\n" <> sources,
      "reconcile_deadline_ms"
    )
  end

  test "the intake block names its unknown and invalid keys" do
    refuse = fn yaml, message ->
      error = assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml), env: %{}) end
      assert error.message =~ message
    end

    refuse.("intake: {nope: 1}\n", ~s(intake: unknown key "nope"))
    refuse.("intake: {type: jetstream}\n", ~s(intake.type: unknown value "jetstream"))
    refuse.("intake: {kafka: {nope: 1}}\n", ~s(intake.kafka: unknown key "nope"))
    refuse.("intake: {pending: {nope: 1}}\n", ~s(intake.pending: unknown key "nope"))
    refuse.("intake: {kafka: {}}\nwal: {type: dual}\n", "intake.type")
    refuse.("intake: {node_id: \"Bad Id\"}\n", "intake.node_id")
    refuse.("intake: {probe_ms: 5}\n", "intake.probe_ms")
    refuse.("intake: {breaker_failures: 0}\n", "intake.breaker_failures")
    refuse.("intake: {retry_after_s: 301}\n", "intake.retry_after_s")
    refuse.("intake: {pending: {max_records: 0}}\n", "intake.pending.max_records")
  end

  # ── lifecycle ───────────────────────────────────────────────────────────────

  test "lifecycle.sinks takes the same sink types a source does" do
    path =
      tmp_config("""
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      lifecycle:
        sinks:
          - {type: kafka, brokers: ["redpanda:9092"], topic: ankusa.lifecycle}
      """)

    config = Config.load!(path: path, env: %{}).config

    assert [{Ankusa.Sink.Kafka, opts}] = config.lifecycle.sinks
    assert opts[:topic] == "ankusa.lifecycle"
  end

  test "without a lifecycle section lifecycle events are off" do
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}")

    assert Config.load!(path: path, env: %{}).config.lifecycle == %{sinks: []}
  end

  test "a lifecycle section without sinks, or with an unknown key, is rejected by name" do
    path = tmp_config("lifecycle: {}")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "lifecycle.sinks"
    assert error.message =~ ~s(missing required key "sinks")

    path = tmp_config("lifecycle: {sinks: [{type: log}], topic: x}")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(lifecycle: unknown key "topic")
  end

  test "a source named like the reserved lifecycle source is rejected" do
    path =
      tmp_config("""
      sources:
        "ankusa:lifecycle": {verify: {type: none}, sinks: [{type: log}]}
      lifecycle:
        sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s("ankusa:lifecycle" is reserved for lifecycle events)
  end

  # ── validation errors ───────────────────────────────────────────────────────

  test "an unknown key names its path, including list indexes" do
    path =
      tmp_config("""
      sources:
        a:
          sinks:
            - {type: http, url: "http://sink.invalid", urll: "http://typo.invalid"}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.a.sinks[0]"
    assert error.message =~ ~s(unknown key "urll")
  end

  test "the removed dispatch.poll_ms key is rejected by name" do
    path = tmp_config("dispatch: {poll_ms: 200}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "dispatch"
    assert error.message =~ ~s(unknown key "poll_ms")
  end

  test "dispatch.attempt_timeout_ms loads, and a non-positive value fails with the key's name" do
    path = tmp_config("dispatch: {attempt_timeout_ms: 2500}\n")
    assert Config.load!(path: path, env: %{}).config.dispatch.attempt_timeout_ms == 2500

    path = tmp_config("dispatch: {attempt_timeout_ms: 0}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "dispatch.attempt_timeout_ms must be a positive integer, got 0"
  end

  test "the removed claim-check keys tokens/remote/max_bytes are rejected by name" do
    for key <- ["tokens", "remote", "max_bytes"] do
      path =
        tmp_config("""
        claim_check: {#{key}: null}
        sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == ~s(claim_check: unknown key "#{key}")
    end
  end

  test "the removed dedup `type:` form on a source is rejected by name" do
    path =
      tmp_config("""
      sources:
        demo:
          verify: {type: none}
          dedup: {type: stripe}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.demo"
    assert error.message =~ ~s(unknown key "dedup")
  end

  test "dedupe accepts a preset, a header map, a json map, and a ttl" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            a: {verify: {type: none}, dedupe: github, sinks: [{type: log}]}
            b: {verify: {type: none}, dedupe: {header: X-Custom-Id}, sinks: [{type: log}]}
            c: {verify: {type: none}, dedupe: {json: data.id, ttl_seconds: 60}, sinks: [{type: log}]}
            d: {verify: {type: none}, dedupe: salesforce, sinks: [{type: log}]}
          """),
        env: %{}
      ).config

    sources = config.source_store |> elem(1) |> Keyword.fetch!(:sources)

    assert sources["a"][:dedupe] == :github
    assert sources["b"][:dedupe] == %{header: "X-Custom-Id"}
    assert sources["c"][:dedupe] == %{json: "data.id", ttl_ms: 60_000}
    assert sources["d"][:dedupe] == :salesforce
    assert Ankusa.Source.new("d", sources["d"]).dedupe.from == {:json, ["id"]}

    # `Source.new/2` (what every fetch builds) folds the header name.
    assert Ankusa.Source.new("b", sources["b"]).dedupe.from == {:header, "x-custom-id"}
  end

  test "a dedupe map with none or several sources, a blank header, or a bad ttl is rejected" do
    for {yaml, fragment} <- [
          {"dedupe: {ttl_seconds: 60}", "set exactly one of preset, header, json"},
          {"dedupe: {header: x-id, json: data.id}", "set exactly one of preset, header, json"},
          {"dedupe: {header: ''}", "must not be empty"},
          {"dedupe: {header: x-id, ttl_seconds: 0}", "must be > 0"},
          {"dedupe: {preset: nope}", ~s(unknown value "nope")}
        ] do
      path =
        tmp_config("""
        sources:
          demo:
            verify: {type: none}
            #{yaml}
            sinks: [{type: log}]
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ "sources.demo.dedupe"
      assert error.message =~ fragment
    end
  end

  test "filter: every form and every rejected form" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            demo:
              verify: {type: none}
              event_type: {json: type}
              sinks:
                - type: log
                - type: kafka
                  brokers: [redpanda:9092]
                  topic: invoices
                  filter: {event_type: [invoice.paid, invoice.failed]}
                - type: http
                  url: https://hooks.example.com/pushes
                  allow_unsigned: true
                  filter:
                    all:
                      - {header.x-github-event: push}
                      - {not: {json.repository.private: "true"}}
                      - {any: [{tenant: acme}, {content_type: {prefix: application/}}]}
                - type: log
                  filter: {event_type: {exists: true}}
          """),
        env: %{}
      ).config

    sources = config.source_store |> elem(1) |> Keyword.fetch!(:sources)
    [log, kafka, http, filtered_log] = sources["demo"][:sinks]

    # The mapping is handed to core as written; core builds the filters.
    assert log == {Ankusa.Sink.Log, []}
    assert {Ankusa.Sink.Kafka, kafka_opts} = kafka
    assert kafka_opts[:filter] == %{"event_type" => ["invoice.paid", "invoice.failed"]}
    assert {Ankusa.Sink.Http, http_opts} = http
    assert %{"all" => [_, _, _]} = http_opts[:filter]
    assert {Ankusa.Sink.Log, [filter: %{"event_type" => %{"exists" => true}}]} = filtered_log

    source = Ankusa.Source.new("demo", sources["demo"])
    assert [nil, %Ankusa.Filter{}, %Ankusa.Filter{}, %Ankusa.Filter{}] = source.filters

    assert Ankusa.Filter.describe(Enum.at(source.filters, 1)) ==
             "event_type in [invoice.paid, invoice.failed]"

    # The admin API's decoder is the same function, so it reads the same form.
    spec = %{
      "verify" => %{"type" => "none"},
      "event_type" => "stripe",
      "sinks" => [%{"type" => "log", "filter" => %{"event_type" => "invoice.paid"}}]
    }

    assert [{Ankusa.Sink.Log, [filter: %{"event_type" => "invoice.paid"}]}] =
             Config.source_from_map!("api", spec)[:sinks]
  end

  test "filter: every rejected form names its path" do
    leaf = fn n -> Enum.map_join(1..n, ", ", fn i -> "{event_type: v#{i}}" end) end
    nest = fn node -> "{all: [#{node}]}" end
    five = "{event_type: a}" |> nest.() |> nest.() |> nest.() |> nest.() |> nest.()
    values = Enum.map_join(1..65, ", ", &"v#{&1}")

    for {yaml, fragment} <- [
          {"filter: nope", "node must be a map"},
          {"filter: {}", "exactly one key, got 0"},
          {"filter: {event_type: a, tenant: b}", "exactly one key, got 2"},
          {"filter: {nope: a}", ~s(field "nope" is not one of)},
          {"filter: {header.: a}", "needs a header name"},
          {"filter: {json.a..b: a}", "needs non-empty segments"},
          {"filter: {event_type: 5}", "takes a string, a list of strings or one operator"},
          {"filter: {event_type: {like: a}}", ~s(unknown operator "like")},
          {"filter: {event_type: {eq: 5}}", "must be a string (quote a number)"},
          {"filter: {event_type: {exists: maybe}}", "exists takes true or false"},
          {"filter: {event_type: {in: []}}", "needs at least one value"},
          {"filter: {all: []}", "all needs a non-empty list of nodes"},
          {"filter: {event_type: [#{values}]}", "at most 64 values"},
          {"filter: {event_type: #{String.duplicate("e", 257)}}", "over 256 bytes"},
          {"filter: {header.#{String.duplicate("h", 129)}: a}", "over 128 bytes"},
          {"filter: {json.#{Enum.join(1..17, ".")}: a}", "more than 16 segments"},
          {"filter: {all: [#{leaf.(33)}]}", "more than 32 conditions"},
          {"filter: #{five}", "more than 4 deep"}
        ] do
      path =
        tmp_config("""
        sources:
          demo:
            verify: {type: none}
            event_type: {json: type}
            sinks:
              - type: log
              - type: log
                #{yaml}
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ "sources.demo.sinks[1].filter: ", yaml
      assert error.message =~ fragment, yaml
    end
  end

  test "filter: a filter that the source cannot serve is refused with its source's path" do
    error =
      assert_raise ConfigError, fn ->
        Config.load!(
          path:
            tmp_config("""
            sources:
              demo:
                verify: {type: none}
                sinks:
                  - type: log
                    filter: {event_type: push}
            """),
          env: %{}
        )
      end

    assert error.message =~ "sources.demo"
    assert error.message =~ "sinks[0] filters on event_type"
  end

  test "filter: lifecycle sinks take none" do
    error =
      assert_raise ConfigError, fn ->
        Config.load!(
          path:
            tmp_config("""
            lifecycle:
              sinks:
                - type: log
                  filter: {tenant: acme}
            """),
          env: %{}
        )
      end

    assert error.message =~ "lifecycle.sinks[0].filter"
    assert error.message =~ "does not apply to lifecycle events"
  end

  test "event_type accepts a preset, a header map and a json map" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            a: {verify: {type: none}, event_type: github, sinks: [{type: log}]}
            b: {verify: {type: none}, event_type: {header: X-Custom-Event}, sinks: [{type: log}]}
            c: {verify: {type: none}, event_type: {json: data.kind}, sinks: [{type: log}]}
            d: {verify: {type: none}, event_type: {preset: slack}, sinks: [{type: log}]}
            e: {verify: {type: none}, sinks: [{type: log}]}
          """),
        env: %{}
      ).config

    sources = config.source_store |> elem(1) |> Keyword.fetch!(:sources)

    assert sources["a"][:event_type] == %{preset: :github}
    assert sources["b"][:event_type] == %{header: "X-Custom-Event"}
    assert sources["c"][:event_type] == %{json: "data.kind"}
    assert sources["d"][:event_type] == %{preset: :slack}
    refute Keyword.has_key?(sources["e"], :event_type)

    assert Ankusa.Source.new("a", sources["a"]).event_type.from == {:header, "x-github-event"}
    assert Ankusa.Source.new("b", sources["b"]).event_type.from == {:header, "x-custom-event"}
    assert Ankusa.Source.new("c", sources["c"]).event_type.from == {:json, ["data", "kind"]}
    assert Ankusa.Source.new("d", sources["d"]).event_type.from == {:json, ["event", "type"]}
    assert Ankusa.Source.new("e", sources["e"]).event_type == nil

    # The admin API's decoder is the same function, so it reads the same forms.
    spec = %{"verify" => %{"type" => "none"}, "sinks" => [%{"type" => "log"}]}

    assert Config.source_from_map!("api", Map.put(spec, "event_type", "stripe"))[:event_type] ==
             %{preset: :stripe}

    assert Config.source_from_map!("api", Map.put(spec, "event_type", %{"json" => "kind"}))[
             :event_type
           ] == %{json: "kind"}
  end

  test "event_type: every rejected form names its path" do
    for {yaml, fragment} <- [
          {"event_type: {}", "set exactly one of preset, header, json"},
          {"event_type: {header: x-id, json: data.id}",
           "set exactly one of preset, header, json"},
          {"event_type: {preset: github, header: x-id}",
           "set exactly one of preset, header, json"},
          {"event_type: {preset: nope}", ~s(unknown value "nope")},
          {"event_type: nope", ~s(unknown value "nope")},
          {"event_type: {header: ''}", "header must be a non-empty string"},
          {"event_type: {header: #{String.duplicate("h", 129)}}", "at most 128 bytes"},
          {"event_type: {json: a..b}", "json path must be 1 to 16 non-empty"},
          {"event_type: {json: '#{Enum.join(1..17, ".")}'}",
           "json path must be 1 to 16 non-empty"},
          {"event_type: {nope: 1}", ~s(unknown key "nope")},
          {"event_type: 5", "sources.demo.event_type"},
          {"event_type: [github]", "sources.demo.event_type"}
        ] do
      path =
        tmp_config("""
        sources:
          demo:
            verify: {type: none}
            #{yaml}
            sinks: [{type: log}]
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ "sources.demo.event_type", yaml
      assert error.message =~ fragment, yaml
      # The core module's own prefix is not repeated in the config error.
      refute error.message =~ ~s(source "demo": event_type), yaml
    end

    assert_raise ConfigError, ~r/sources\.api\.event_type/, fn ->
      Config.source_from_map!("api", %{
        "verify" => %{"type" => "none"},
        "event_type" => %{"json" => "a..b"},
        "sinks" => [%{"type" => "log"}]
      })
    end
  end

  test "templated sinks load with the strings as written, and Source.new compiles them" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            demo:
              verify: {type: none}
              event_type: {json: type}
              sinks:
                - {type: kafka, brokers: ["k:9092"], topic: "events.{{ event_type ?? other }}", key: "{{ tenant }}"}
                - {type: rabbitmq, exchange: x, routing_key: "{{ event_type }}"}
                - {type: nats, servers: ["n:4222"], subject: "hooks.{{ tenant }}.{{ source }}"}
                - {type: redis, url: "redis://r:6379", channel: "c.{{ source }}"}
                - {type: sqs, queue_url: "https://sqs.us-east-1.amazonaws.com/1/q.fifo", region: us-east-1, message_group_id: "{{ tenant }}"}
                - {type: google_pubsub, project: p, topic: t, ordering_key: "{{ id }}"}
                - type: http
                  url: "https://hooks.example.com/t/{{ tenant }}?e={{ header.x-github-event ?? none }}"
                  headers: {x-event: "{{ event_type }}", x-static: "1"}
                  allow_unsigned: true
          """),
        env: %{}
      ).config

    opts = config.source_store |> elem(1) |> Keyword.fetch!(:sources) |> Map.fetch!("demo")
    assert [{Ankusa.Sink.Kafka, kafka} | _] = opts[:sinks]
    assert kafka[:topic] == "events.{{ event_type ?? other }}"

    sinks = Ankusa.Source.new("demo", opts).sinks

    assert [
             {_, kafka},
             {_, rabbit},
             {_, nats},
             {_, redis},
             {_, sqs},
             {_, pubsub},
             {_, http}
           ] = sinks

    assert {:template, ["events.", {:var, "event_type", "other"}]} = kafka[:topic]
    assert {:template, [{:var, "tenant", nil}]} = kafka[:key]
    assert {:template, [{:var, "event_type", nil}]} = rabbit[:routing_key]
    assert {:template, ["hooks.", _, ".", _]} = nats[:subject]
    assert {:template, ["c.", {:var, "source", nil}]} = redis[:channel]
    assert {:template, [{:var, "tenant", nil}]} = sqs[:message_group_id]
    assert {:template, [{:var, "id", nil}]} = pubsub[:ordering_key]

    assert {:template, ["https://hooks.example.com/t/", {:var, "tenant", nil}, "?e=", _]} =
             http[:url]

    assert [{"x-event", {:template, _}}, {"x-static", "1"}] = http[:headers]
  end

  test "templated url: host rule" do
    http = fn url ->
      """
      sources:
        demo:
          verify: {type: none}
          sinks:
            - type: http
              url: "#{url}"
              allow_unsigned: true
      """
    end

    for url <- [
          "https://hooks.example.com/{{ tenant }}",
          "https://hooks.example.com:8443/t/{{ tenant }}/{{ event_type ?? x }}?a=1",
          "https://hooks.example.com/t?e={{ id }}",
          "HTTPS://hooks.example.com/{{ tenant }}"
        ] do
      assert %{config: _} = Config.load!(path: tmp_config(http.(url)), env: %{}), url
    end

    for url <- [
          "https://{{ tenant }}.example.com/x",
          "https://hooks.{{ tenant }}.example.com/x",
          "https://hooks.example.com{{ tenant }}",
          "https://hooks.example.com?e={{ id }}",
          "https://user:{{ tenant }}@hooks.example.com/x",
          "{{ tenant }}://hooks.example.com/x",
          "{{ tenant }}"
        ] do
      error =
        assert_raise ConfigError, fn -> Config.load!(path: tmp_config(http.(url)), env: %{}) end

      assert error.message ==
               "sources.demo.sinks[0].url: templates are allowed after the host, not in it",
             url
    end

    # the literal prefix is still held to the scheme rule
    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: tmp_config(http.("http://hooks.example.com/{{ tenant }}")), env: %{})
      end

    assert error.message =~ "sources.demo.sinks[0].url: must be an https:// URL"

    # the admin API's decoder runs the same checks
    assert_raise ConfigError,
                 ~r/sources\.api\.sinks\[0\]\.url: templates are allowed after the host/,
                 fn ->
                   Config.source_from_map!("api", %{
                     "verify" => %{"type" => "none"},
                     "sinks" => [
                       %{
                         "type" => "http",
                         "url" => "https://{{ tenant }}.example.com/",
                         "allow_unsigned" => true
                       }
                     ]
                   })
                 end
  end

  test "templates on a non-templatable key are refused" do
    for {sink, key} <- [
          {"{type: sqs, queue_url: \"https://sqs.us-east-1.amazonaws.com/{{ tenant }}\", region: us-east-1}",
           "queue_url"},
          {"{type: google_pubsub, project: p, topic: \"{{ tenant }}\"}", "topic"},
          {"{type: google_pubsub, project: \"{{ tenant }}\", topic: t}", "project"},
          {"{type: rabbitmq, exchange: \"{{ tenant }}\"}", "exchange"},
          {"{type: rabbitmq, exchange: x, url: \"amqp://{{ tenant }}\"}", "url"},
          {"{type: redis, url: \"redis://{{ tenant }}\", channel: c}", "url"},
          {"{type: kafka, brokers: [\"{{ tenant }}:9092\"], topic: t}", "brokers"},
          {"{type: nats, servers: [\"{{ tenant }}:4222\"], subject: s}", "servers"}
        ] do
      path =
        tmp_config("""
        sources:
          demo:
            verify: {type: none}
            sinks: [#{sink}]
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end

      assert error.message == "sources.demo.sinks[0]: templates are not supported on #{key}",
             sink
    end

    # lifecycle events have no hook to read a variable from
    error =
      assert_raise ConfigError, fn ->
        Config.load!(
          path:
            tmp_config("""
            lifecycle:
              sinks: [{type: kafka, brokers: ["k:9092"], topic: "events.{{ source }}"}]
            sources:
              demo: {verify: {type: none}, sinks: [{type: log}]}
            """),
          env: %{}
        )
      end

    assert error.message == "lifecycle.sinks: templates are not supported on lifecycle sinks"
  end

  test "a malformed template names the sink key it is on" do
    for {sink, fragment} <- [
          {"{type: kafka, brokers: [\"k:9092\"], topic: \"{{ nope }}\"}",
           ~s(sources.demo.sinks[0].topic: unknown variable "nope")},
          {"{type: nats, servers: [\"n:4222\"], subject: \"a.{{ tenant\"}",
           "sources.demo.sinks[0].subject: unclosed {{"},
          {"{type: redis, url: \"redis://r\", channel: \"{{ }}\"}",
           "sources.demo.sinks[0].channel: empty {{ }}"},
          {"{type: kafka, brokers: [\"k:9092\"], topic: t, key: \"{{ tenant ?? a b }}\"}",
           "sources.demo.sinks[0].key: the fallback of {{ tenant }}"},
          {"{type: http, url: \"https://h.example.com/\", allow_unsigned: true, headers: {x-e: \"{{ header. }}\"}}",
           "sources.demo.sinks[0].headers.x-e: header. needs a header name"}
        ] do
      path =
        tmp_config("""
        sources:
          demo:
            verify: {type: none}
            sinks: [#{sink}]
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ fragment, sink
    end

    assert_raise ConfigError, ~r/sources\.api\.sinks\[0\]\.topic: unknown variable/, fn ->
      Config.source_from_map!("api", %{
        "verify" => %{"type" => "none"},
        "sinks" => [%{"type" => "kafka", "brokers" => ["k:9092"], "topic" => "{{ nope }}"}]
      })
    end
  end

  test "forward_headers accepts a list (lowercased) or nothing, and rejects other shapes" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            a: {verify: {type: none}, forward_headers: [X-GitHub-Event], sinks: [{type: log}]}
            b: {verify: {type: none}, forward_headers: [], sinks: [{type: log}]}
            c: {verify: {type: none}, sinks: [{type: log}]}
          """),
        env: %{}
      ).config

    sources = config.source_store |> elem(1) |> Keyword.fetch!(:sources)

    assert sources["a"][:forward_headers] == ["x-github-event"]
    assert sources["b"][:forward_headers] == []
    assert sources["c"][:forward_headers] == nil

    # The list survives `Source.new/2` — `[]` means "forward nothing", not an
    # error, and every fetch builds the struct through this path.
    assert Ankusa.Source.new("b", sources["b"]).forward_headers == []
    assert Ankusa.Source.new("a", sources["a"]).forward_headers == ["x-github-event"]
    assert Ankusa.Source.new("c", sources["c"]).forward_headers == :default

    path =
      tmp_config("""
      sources:
        demo:
          verify: {type: none}
          forward_headers: X-GitHub-Event
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.demo.forward_headers"
    assert error.message =~ "a list of header names"
  end

  test "max_headers and forward_headers_max_bytes parse, reach the Source, and must be positive" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            a: {verify: {type: none}, max_headers: 8, forward_headers_max_bytes: 2048, sinks: [{type: log}]}
            b: {verify: {type: none}, sinks: [{type: log}]}
          """),
        env: %{}
      ).config

    sources = config.source_store |> elem(1) |> Keyword.fetch!(:sources)

    assert sources["a"][:max_headers] == 8
    assert sources["a"][:forward_headers_max_bytes] == 2048
    refute Keyword.has_key?(sources["b"], :max_headers)
    refute Keyword.has_key?(sources["b"], :forward_headers_max_bytes)

    a = Ankusa.Source.new("a", sources["a"])
    assert {a.max_headers, a.forward_headers_max_bytes} == {8, 2048}
    b = Ankusa.Source.new("b", sources["b"])
    assert {b.max_headers, b.forward_headers_max_bytes} == {64, 16_384}

    for {key, value} <- [max_headers: 0, forward_headers_max_bytes: -5] do
      path =
        tmp_config("""
        sources:
          demo: {verify: {type: none}, #{key}: #{value}, sinks: [{type: log}]}
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ "sources.demo.#{key}"
      assert error.message =~ "must be > 0"
    end
  end

  test "rabbitmq, nats and redis sinks take max_message_bytes, and it must be positive" do
    config =
      Config.load!(
        path:
          tmp_config("""
          sources:
            demo:
              verify: {type: none}
              sinks:
                - {type: rabbitmq, exchange: ex, max_message_bytes: 2048}
                - {type: nats, servers: ["h:4222"], subject: s, max_message_bytes: 4096}
                - {type: redis, url: "redis://h", channel: c, max_message_bytes: 8192}
          """),
        env: %{}
      ).config

    sources = config.source_store |> elem(1) |> Keyword.fetch!(:sources)

    assert [
             {Ankusa.Sink.RabbitMQ, rabbitmq},
             {Ankusa.Sink.NATS, nats},
             {Ankusa.Sink.Redis, redis}
           ] = sources["demo"][:sinks]

    assert {rabbitmq[:max_message_bytes], nats[:max_message_bytes], redis[:max_message_bytes]} ==
             {2048, 4096, 8192}

    path =
      tmp_config("""
      sources:
        demo:
          verify: {type: none}
          sinks:
            - {type: nats, servers: ["h:4222"], subject: s, max_message_bytes: 0}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.demo.sinks"
    assert error.message =~ "max_message_bytes"
  end

  test "DEL-2: dispatch.retry.max_elapsed_ms and dispatch.max_retry_after_ms load, with core's ranges" do
    default = Config.load!(path: tmp_config("{}\n"), env: %{}).config.dispatch
    assert default.max_retry_after_ms == 3_600_000
    assert default.retry == {Ankusa.RetryPolicy.Exponential, []}

    path =
      tmp_config("""
      dispatch:
        max_retry_after_ms: 5000
        retry: {max_elapsed_ms: 7200000, max_attempts: 10, jitter: false}
      """)

    dispatch = Config.load!(path: path, env: %{}).config.dispatch
    assert dispatch.max_retry_after_ms == 5_000
    assert {Ankusa.RetryPolicy.Exponential, opts} = dispatch.retry
    assert Enum.sort(opts) == [jitter: false, max_attempts: 10, max_elapsed_ms: 7_200_000]

    for {yaml, message} <- [
          {"dispatch: {retry: {max_elapsed_ms: 10}}",
           "dispatch.retry.max_elapsed_ms must be an integer from 1000 to 2592000000, got 10"},
          {"dispatch: {max_retry_after_ms: 5}",
           "dispatch.max_retry_after_ms must be an integer from 1000 to 86400000, got 5"},
          {"dispatch: {retry: {max_elapsed_ms: soon}}",
           ~s(dispatch.retry.max_elapsed_ms: expected an integer, got "soon")}
        ] do
      error =
        assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml <> "\n"), env: %{}) end

      assert error.message == message
    end
  end

  test "DEL-2: sources.<id>.retry loads onto the source and fails naming the key" do
    path =
      tmp_config("""
      sources:
        a: {verify: {type: none}, retry: {max_elapsed_ms: 60000, jitter: false}, sinks: [{type: log}]}
        b: {verify: {type: none}, sinks: [{type: log}]}
      """)

    {Ankusa.SourceStore.Static, opts} = Config.load!(path: path, env: %{}).config.source_store
    sources = opts[:sources]
    assert Enum.sort(sources["a"][:retry]) == [jitter: false, max_elapsed_ms: 60_000]
    assert sources["b"][:retry] == nil
    assert Ankusa.Source.new("a", sources["a"]).retry == sources["a"][:retry]

    for {retry, message} <- [
          {"{max_elapsed_ms: 10}", "sources.demo.retry.max_elapsed_ms must be an integer from"},
          {"{max_attempts: 0}", "sources.demo.retry.max_attempts must be an integer from"},
          {"{attempts: 3}", ~s(unknown key "attempts")},
          {"{jitter: 1}", "sources.demo.retry.jitter"}
        ] do
      bad =
        tmp_config("""
        sources:
          demo: {verify: {type: none}, retry: #{retry}, sinks: [{type: log}]}
        """)

      error = assert_raise ConfigError, fn -> Config.load!(path: bad, env: %{}) end
      assert error.message =~ message
    end
  end

  test "store_headers: the http lists and a source override parse, lowercase, and reject other shapes" do
    default = Ankusa.Edge.StoredHeaders.default()
    assert Config.load!(path: tmp_config("{}\n"), env: %{}).config.store_headers == default

    config =
      Config.load!(
        path:
          tmp_config("""
          http:
            store_headers: {drop: [Authorization, X-Foo], hash: [X-Tenant-Token]}
          sources:
            a: {verify: {type: none}, store_headers: {hash: [Cookie]}, sinks: [{type: log}]}
            b: {verify: {type: none}, store_headers: {drop: []}, sinks: [{type: log}]}
            c: {verify: {type: none}, sinks: [{type: log}]}
          """),
        env: %{}
      ).config

    assert config.store_headers == %{drop: ["authorization", "x-foo"], hash: ["x-tenant-token"]}

    {Ankusa.SourceStore.Static, opts} = config.source_store
    sources = opts[:sources]
    assert sources["a"][:store_headers] == %{hash: ["cookie"]}
    assert sources["b"][:store_headers] == %{drop: []}
    assert sources["c"][:store_headers] == nil
    assert Ankusa.Source.new("a", sources["a"]).store_headers == %{drop: nil, hash: ["cookie"]}

    # only `hash` given: `drop` keeps the default
    only_hash = tmp_config("http: {store_headers: {hash: [x-a]}}\n")

    assert Config.load!(path: only_hash, env: %{}).config.store_headers ==
             %{drop: default.drop, hash: ["x-a"]}

    path =
      tmp_config("""
      sources:
        demo:
          verify: {type: none}
          store_headers: {drop: authorization}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.demo.store_headers.drop"
    assert error.message =~ "a list of header names"

    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: tmp_config("http: {store_headers: [authorization]}\n"), env: %{})
      end

    assert error.message =~ "http.store_headers"
    assert error.message =~ "a mapping"

    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: tmp_config("http: {store_headers: {keep: []}}\n"), env: %{})
      end

    assert error.message =~ "http.store_headers"
    assert error.message =~ "keep"
  end

  test "an unknown verifier type lists the valid ones" do
    path =
      tmp_config("""
      sources:
        a:
          verify: {type: strip}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(sources.a.verify.type: unknown value "strip")
    assert error.message =~ "none, stripe, github, standard_webhooks"
  end

  test "a wrong type says what it wanted" do
    path = tmp_config("http: {port: fast}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(http.port: expected an integer, got "fast")
  end

  test "a signature verifier without a secret is rejected" do
    path =
      tmp_config("""
      sources:
        a:
          verify: {type: stripe}
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(sources.a.verify: missing required key "secret")
  end

  test "a verifier secret may be a list, for a rotation window" do
    path =
      tmp_config("""
      sources:
        a:
          verify: {type: stripe, secret: ["${A}", "${B}"]}
          sinks: [{type: log}]
      """)

    config = Config.load!(path: path, env: %{"A" => "a", "B" => "b"}).config
    assert %{verifier: {Ankusa.Verifier.Hmac, opts}} = source_from(config, "a")
    assert opts[:secret] == ["a", "b"]
  end

  test "a verifier secret must be a non-empty string or a list of them" do
    for {secret, message} <- [
          {"[]", "sources.a.verify.secret: expected a string or a list of strings, got []"},
          {"[a, 1]",
           ~s(sources.a.verify.secret: expected a string or a list of strings, got ["a", 1])},
          {"[a, b, c, d, e, f, g, h, i]", "sources.a.verify.secret: at most 8 secrets, got 9"},
          # An empty HMAC key verifies whatever anyone signs with it, so an
          # unset `${VAR:-}` is a load error, not a skipped rotation slot.
          {~s("${UNSET:-}"), "sources.a.verify.secret: must not be empty"},
          {~s(["${A}", "${UNSET:-}"]), "sources.a.verify.secret[1]: must not be empty"}
        ] do
      path =
        tmp_config(
          "sources: {a: {verify: {type: stripe, secret: #{secret}}, sinks: [{type: log}]}}\n"
        )

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{"A" => "a"}) end
      assert error.message == message
    end
  end

  test "a source with no sinks is rejected" do
    path = tmp_config("sources: {a: {verify: {type: none}, sinks: []}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.a.sinks: must not be empty"
  end

  test "a missing file named by ANKUSA_CONFIG is a startup error" do
    error =
      assert_raise ConfigError, fn ->
        Config.load!(env: %{"ANKUSA_CONFIG" => "/nope/ankusa.yml"})
      end

    assert error.message == "config file /nope/ankusa.yml not found (ANKUSA_CONFIG)"
  end

  test "a YAML syntax error names the file and the position" do
    path = tmp_config("http:\n  port: 4000\n   bad-indent: 1\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ path
    assert error.message =~ "line"
  end

  # ── translation: routes ─────────────────────────────────────────────────────

  test "routes are off unless the file says otherwise" do
    path = tmp_config("http: {port: 4000}\n")

    assert Config.load!(path: path, env: %{}).config.routes == Ankusa.Config.new().routes
  end

  test "a routes section maps to core's routes config" do
    path =
      tmp_config("""
      routes:
        enabled: true
        max_routes: 50
        memory_budget_bytes: 100000000
        log_sample: 0
        ip_denied_status: 404
        trusted_proxies: ["10.0.0.0/8", "192.168.0.0/16"]
        store: {type: ets}
        cache: {max_size: 100, ttl_ms: 1000, negative_ttl_ms: 500, gc_interval_ms: 10000}
        ip_rules:
          default: deny
          rules:
            - {action: allow, cidr: "203.0.113.0/24"}
        admin: {port: 4100}
        seed:
          - {id: seed, path: "/hooks/seed", methods: [POST], metadata: {owner: acme}}
          - {id: bound, path: "/hooks/bound", tenant_id: acme, source_id: "acme.billing"}
      """)

    routes = Config.load!(path: path, env: %{}).config.routes

    assert routes.enabled
    assert routes.max_routes == 50
    assert routes.memory_budget_bytes == 100_000_000
    assert routes.log_sample == 0
    assert routes.ip_denied_status == 404
    assert routes.trusted_proxies == ["10.0.0.0/8", "192.168.0.0/16"]
    assert routes.store == {Ankusa.Routes.Store.ETS, []}

    assert routes.cache == %{
             max_size: 100,
             ttl_ms: 1000,
             negative_ttl_ms: 500,
             gc_interval_ms: 10_000
           }

    assert routes.ip_rules == %{
             default: :deny,
             rules: [%{action: :allow, cidr: "203.0.113.0/24"}]
           }

    assert Map.delete(routes.admin, :auth) == %{port: 4100, ip: "127.0.0.1", tls: nil}

    assert [
             %{"id" => "seed", "path" => "/hooks/seed", "metadata" => %{"owner" => "acme"}},
             %{
               "id" => "bound",
               "path" => "/hooks/bound",
               "tenant_id" => "acme",
               "source_id" => "acme.billing"
             }
           ] = routes.seed
  end

  test "a redis store is selected by type, or by a url with no type" do
    for store <- [
          "{type: redis, url: redis://cache:6379, namespace: ankusa:routes}",
          "{url: redis://cache:6379}"
        ] do
      path = tmp_config("routes: {enabled: true, store: #{store}}\n")

      routes = Config.load!(path: path, env: %{}).config.routes

      assert {Ankusa.Routes.Store.Redis, opts} = routes.store
      assert opts[:url] == "redis://cache:6379"
    end

    path =
      tmp_config("""
      routes:
        enabled: true
        store: {type: redis, url: redis://cache:6379, namespace: ankusa:routes, tick_ms: 5000, timeout_ms: 2000, load_timeout_ms: 90000}
      """)

    assert {Ankusa.Routes.Store.Redis, opts} =
             Config.load!(path: path, env: %{}).config.routes.store

    assert opts[:namespace] == "ankusa:routes"
    assert opts[:tick_ms] == 5000
    assert opts[:timeout_ms] == 2000
    assert opts[:load_timeout_ms] == 90_000
  end

  test "a url with type: ets is rejected instead of silently dropped" do
    path = tmp_config("routes: {enabled: true, store: {type: ets, url: redis://cache:6379}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(routes.store: "url" is only valid with type: redis)
    assert error.message =~ "set type: redis or remove it"

    # The env override is a url too, and the shipped reference.yml has
    # `type: ets` live: setting only ANKUSA_ROUTES_STORE_URL must not look like
    # it shares definitions with the rest of the fleet.
    path = tmp_config("routes: {enabled: true, store: {type: ets}}\n")

    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: path, env: %{"ANKUSA_ROUTES_STORE_URL" => "redis://from-env:6379"})
      end

    assert error.message =~ ~s(routes.store: "url" is only valid with type: redis)

    # Absent and explicitly null are the same thing: not set.
    path = tmp_config("routes: {enabled: true, store: {url: null}}\n")

    assert Config.load!(path: path, env: %{}).config.routes.store ==
             {Ankusa.Routes.Store.ETS, []}
  end

  test "namespace and tick_ms with an ets store are rejected, and all keys are named at once" do
    path = tmp_config("routes: {enabled: true, store: {namespace: ankusa:routes}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(routes.store: "namespace" is only valid with type: redis)

    path = tmp_config("routes: {enabled: true, store: {tick_ms: 5000}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(routes.store: "tick_ms" is only valid with type: redis)

    path =
      tmp_config(
        "routes: {enabled: true, store: {type: ets, url: redis://cache:6379, tick_ms: 5000}}\n"
      )

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s("url", "tick_ms" are only valid with type: redis)
    assert error.message =~ "set type: redis or remove them"
  end

  test "timeout_ms and load_timeout_ms with an ets store are rejected" do
    for key <- ~w(timeout_ms load_timeout_ms) do
      path = tmp_config("routes: {enabled: true, store: {#{key}: 5000}}\n")

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ ~s(routes.store: "#{key}" is only valid with type: redis)
    end
  end

  test "type: redis without a url is rejected" do
    path = tmp_config("routes: {enabled: true, store: {type: redis}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(routes.store: missing required key "url")
  end

  test "an unknown store type lists the valid ones" do
    path = tmp_config("routes: {enabled: true, store: {type: cluster}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(routes.store.type: unknown value "cluster")
    assert error.message =~ "ets, redis"
  end

  test "ANKUSA_ROUTES_ENABLED takes true/false in any case and nothing else" do
    path = tmp_config("routes: {enabled: false}\n")

    for value <- ["true", "TRUE", "True"] do
      loaded = Config.load!(path: path, env: %{"ANKUSA_ROUTES_ENABLED" => value})
      assert loaded.config.routes.enabled
    end

    for value <- ["false", "FALSE", "False"] do
      loaded = Config.load!(path: path, env: %{"ANKUSA_ROUTES_ENABLED" => value})
      refute loaded.config.routes.enabled
    end

    for value <- ["1", ""] do
      error =
        assert_raise ConfigError, fn ->
          Config.load!(path: path, env: %{"ANKUSA_ROUTES_ENABLED" => value})
        end

      assert error.message == ~s(routes.enabled: expected a boolean, got #{inspect(value)})
    end
  end

  test "an unknown ip_rules default or rule action is rejected by name" do
    path = tmp_config("routes: {enabled: true, ip_rules: {default: block}}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(routes.ip_rules.default: unknown value "block")
    assert error.message =~ "expected one of allow, deny"

    path =
      tmp_config("""
      routes:
        enabled: true
        ip_rules:
          rules:
            - {action: drop, cidr: "10.0.0.0/8"}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(routes.ip_rules.rules[0].action: unknown value "drop")
    assert error.message =~ "expected one of allow, deny"
  end

  test "routes: {enabled: true} keeps every core default" do
    path = tmp_config("routes: {enabled: true}\n")

    routes = Config.load!(path: path, env: %{}).config.routes

    assert routes.enabled
    assert routes.max_routes == 1_000_000
    assert routes.memory_budget_bytes == 8_589_934_592
    assert routes.store == {Ankusa.Routes.Store.ETS, []}
    assert Map.delete(routes.admin, :auth) == %{port: 4003, ip: "127.0.0.1", tls: nil}
    assert routes.ip_denied_status == 403
    assert routes.log_sample == 100
    assert routes.trusted_proxies == []
    assert routes.ip_rules == %{default: :allow, rules: []}

    assert routes.cache == %{
             max_size: 50_000,
             ttl_ms: 30_000,
             negative_ttl_ms: 5_000,
             gc_interval_ms: 60_000
           }
  end

  test "trusted_proxies takes a list or one comma-separated string" do
    for value <- [~s(["10.0.0.0/8", "192.168.0.0/16"]), ~s("10.0.0.0/8, 192.168.0.0/16")] do
      path = tmp_config("routes: {enabled: true, trusted_proxies: #{value}}\n")

      assert Config.load!(path: path, env: %{}).config.routes.trusted_proxies ==
               ["10.0.0.0/8", "192.168.0.0/16"]
    end

    # An empty list is "no proxies", the default — not the empty-list error.
    path = tmp_config("routes: {enabled: true, trusted_proxies: []}\n")
    assert Config.load!(path: path, env: %{}).config.routes.trusted_proxies == []
  end

  test "the routes env overrides win over the file" do
    path =
      tmp_config("""
      routes:
        enabled: false
        store: {type: redis, url: redis://from-file:6379}
      """)

    env = %{
      "ANKUSA_ROUTES_ENABLED" => "true",
      "ANKUSA_ROUTES_STORE_URL" => "redis://from-env:6379"
    }

    routes = Config.load!(path: path, env: env).config.routes

    assert routes.enabled
    assert {Ankusa.Routes.Store.Redis, opts} = routes.store
    assert opts[:url] == "redis://from-env:6379"
  end

  test "an unknown routes key is rejected by name, at every level" do
    path = tmp_config("routes: {enabled: true, foo: 1}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(routes: unknown key "foo")

    path = tmp_config("routes: {enabled: true, cache: {ttl: 1}}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(routes.cache: unknown key "ttl")

    path = tmp_config("routes: {enabled: true, seed: [{id: a, pth: /x}]}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(routes.seed[0]: unknown key "pth")

    path = tmp_config("routes: {enabled: true, admin: {token: t}}\n")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(routes.admin: unknown key "token")
  end

  test "core's route validation runs at load, so check-config catches a bad rule" do
    path =
      tmp_config("""
      routes:
        enabled: true
        ip_rules: {rules: [{action: allow, cidr: "10.0.0.0/33"}]}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end

    assert error.message =~
             ~s(routes.ip_rules.rules are invalid: rule 0: invalid cidr "10.0.0.0/33")
  end

  # ── translation: rate limits ────────────────────────────────────────────────

  test "the fleet scopes and the fleet store map to core's config" do
    path =
      tmp_config("""
      rate_limits:
        scope: fleet
        default: {rate: 10, burst: 20}
      dedupe: {scope: fleet}
      fleet:
        store: {url: "${FLEET_REDIS}", namespace: "ankusa:fleet:prod", pool_size: 8}
        timeout_ms: 15
        pending_ttl_ms: 20000
        breaker_window_ms: 2000
        breaker_min_calls: 50
        breaker_failure_rate: 0.25
        breaker_open_ms: 10000
      """)

    config = Config.load!(path: path, env: %{"FLEET_REDIS" => "redis://redis:6379"}).config

    assert config.rate_limits.scope == :fleet
    assert config.rate_limits.overrides == :node
    assert config.dedupe.scope == :fleet

    assert config.fleet == %{
             store:
               {Ankusa.RateLimiter.Store.Redis,
                [url: "redis://redis:6379", namespace: "ankusa:fleet:prod", pool_size: 8]},
             timeout_ms: 15,
             pending_ttl_ms: 20_000,
             breaker_window_ms: 2_000,
             breaker_min_calls: 50,
             breaker_failure_rate: 0.25,
             breaker_open_ms: 10_000
           }
  end

  test "the readiness keys (OPS-5) map to core's listener and queue keys and are range checked" do
    config =
      Config.load!(
        path:
          tmp_config("""
          node: {min_free_bytes: 10737418240}
          health: {sink_error_window_ms: 2500}
          queue: {max_oldest_due_ms: 300000}
          """),
        env: %{}
      ).config

    assert config.listener.ready_sink_error_window_ms == 2_500
    assert config.listener.ready_min_free_bytes == 10_737_418_240
    # The rest of `listener` and `queue` keeps core's defaults.
    assert config.listener.max_connections == %Ankusa.Config{}.listener.max_connections
    assert config.queue.max_oldest_due_ms == 300_000
    assert config.queue.dlq == %Ankusa.Config{}.queue.dlq

    for {yaml, message} <- [
          {"node: {min_free_bytes: 0}",
           "listener.ready_min_free_bytes must be nil or an integer >= 1, got 0"},
          {"node: {min_free_bytes: lots}",
           ~s(node.min_free_bytes: expected an integer, got "lots")},
          {"health: {sink_error_window_ms: 0}",
           "listener.ready_sink_error_window_ms must be a positive integer, got 0"},
          {"health: {window: 1}", ~s(health: unknown key "window")},
          {"queue: {max_oldest_due_ms: -1}",
           "queue.max_oldest_due_ms must be nil or an integer >= 1, got -1"}
        ] do
      error =
        assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml <> "\n"), env: %{}) end

      assert Exception.message(error) =~ message
    end
  end

  test "the drain keys (OPS-4) map to core's listener keys and are range checked" do
    config =
      Config.load!(
        path: tmp_config("listener: {drain_delay_ms: 1000, drain_timeout_ms: 40000}\n"),
        env: %{}
      ).config

    assert config.listener.drain_delay_ms == 1_000
    assert config.listener.drain_timeout_ms == 40_000
    assert config.listener.max_connections == %Ankusa.Config{}.listener.max_connections

    for {yaml, message} <- [
          {"listener: {drain_delay_ms: -1}",
           "listener.drain_delay_ms must be a non-negative integer, got -1"},
          {"listener: {drain_timeout_ms: 0}",
           "listener.drain_timeout_ms must be a positive integer, got 0"},
          {"listener: {drain_timeout_ms: 5000}",
           "listener.drain_timeout_ms (5000) must be at least the ingress listener's shutdown timeout (22000 ms"}
        ] do
      error =
        assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml <> "\n"), env: %{}) end

      assert Exception.message(error) =~ message
    end
  end

  test "node.region maps to core's dispatch.region, ANKUSA_REGION overrides it, both range checked" do
    path = tmp_config("node: {region: eu-west-1}\ndispatch: {batch: 64}\n")

    config = Config.load!(path: path, env: %{}).config
    assert config.dispatch.region == "eu-west-1"
    # The rest of `dispatch` is the file's and core's, not replaced by the region.
    assert config.dispatch.batch == 64
    assert config.dispatch.concurrency == %Ankusa.Config{}.dispatch.concurrency

    assert Config.load!(path: path, env: %{"ANKUSA_REGION" => "us-east-1"}).config.dispatch.region ==
             "us-east-1"

    assert Config.load!(path: tmp_config("node: {}\n"), env: %{}).config.dispatch.region == nil

    for {yaml, message} <- [
          {"node: {region: 7}", ~s(node.region: expected a string, got 7)},
          {~s(node: {region: ""}),
           ~s(dispatch.region must be nil or a non-empty string of at most 64 bytes, got "")}
        ] do
      error =
        assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml <> "\n"), env: %{}) end

      assert Exception.message(error) =~ message
    end
  end

  test "rate_limits.overrides: fleet keeps the overrides and suspensions in the fleet store" do
    path =
      tmp_config("""
      rate_limits: {overrides: fleet, default: {rate: 10, burst: 20}}
      fleet: {store: {url: "redis://redis:6379", namespace: "ankusa:fleet:prod"}}
      """)

    config = Config.load!(path: path, env: %{}).config

    assert config.rate_limits.overrides == :fleet
    assert config.rate_limits.scope == :node

    assert {Ankusa.RateLimiter.Store.Redis, [url: "redis://redis:6379", namespace: _]} =
             config.fleet.store
  end

  test "no fleet keys means node scope, as core defaults" do
    config = Config.load!(path: tmp_config("node: {}\n"), env: %{}).config

    assert config.rate_limits.scope == :node
    assert config.rate_limits.overrides == :node
    assert config.dedupe == %Ankusa.Config{}.dedupe
    assert config.fleet == %Ankusa.Config{}.fleet
  end

  test "dedupe.max_entries, max_entries_per_tenant and max_json_bytes map to core's config and are range checked" do
    config =
      Config.load!(
        path:
          tmp_config(
            "dedupe: {max_entries: 500, max_entries_per_tenant: 50, max_json_bytes: 2048}\n"
          ),
        env: %{}
      ).config

    assert config.dedupe == %{
             scope: :node,
             max_entries: 500,
             max_entries_per_tenant: 50,
             max_json_bytes: 2048
           }

    for {yaml, message} <- [
          {"dedupe: {max_entries: 0}", "dedupe.max_entries must be an integer >= 1, got 0"},
          {"dedupe: {max_entries_per_tenant: 0}",
           "dedupe.max_entries_per_tenant must be an integer >= 1, got 0"},
          {"dedupe: {max_json_bytes: 0}", "dedupe.max_json_bytes must be an integer >= 1, got 0"},
          {"dedupe: {max_entries: lots}", ~s(dedupe.max_entries: expected an integer, got "lots")}
        ] do
      error =
        assert_raise ConfigError, fn ->
          Config.load!(path: tmp_config(yaml <> "\n"), env: %{})
        end

      assert Exception.message(error) =~ message
    end
  end

  test "a bad fleet key names the key, and core's ranges and scope rules come back as core's message" do
    for {yaml, message} <- [
          {"fleet: {timeouts: 1}", ~s(fleet: unknown key "timeouts")},
          {"fleet: {store: {type: memcached, url: x}}",
           ~s(fleet.store.type: unknown value "memcached")},
          {"fleet: {store: {namespace: x}}", ~s(fleet.store: missing required key "url")},
          {"fleet: {timeout_ms: soon}", ~s(fleet.timeout_ms: expected an integer, got "soon")},
          {"fleet: {timeout_ms: 0}", "fleet.timeout_ms must be an integer from 1 to 1000, got 0"},
          {"rate_limits: {scope: cluster}", ~s(rate_limits.scope: unknown value "cluster")},
          {"rate_limits: {overrides: cluster}",
           ~s(rate_limits.overrides: unknown value "cluster")},
          {"dedupe: {scope: fleet}", "dedupe.scope: :fleet needs fleet.store"},
          {"rate_limits: {scope: fleet}", "rate_limits.scope: :fleet needs fleet.store"},
          {"rate_limits: {overrides: fleet}", "rate_limits.overrides: :fleet needs a fleet.store"}
        ] do
      error =
        assert_raise ConfigError, fn ->
          Config.load!(path: tmp_config(yaml <> "\n"), env: %{})
        end

      assert error.message =~ message
    end
  end

  test "a rate_limits section maps to core's rate_limits config" do
    path =
      tmp_config("""
      rate_limits:
        default: {rate: 0.5, burst: 5}
        tenants:
          acme: {rate: 100, burst: 200}
          globex: {rate: "${GLOBEX_RATE}", burst: "10"}
      """)

    rate_limits = Config.load!(path: path, env: %{"GLOBEX_RATE" => "12.5"}).config.rate_limits

    assert rate_limits ==
             Map.merge(%Ankusa.Config{}.rate_limits, %{
               default: %{rate: 0.5, burst: 5},
               tenants: %{
                 "acme" => %{rate: 100, burst: 200},
                 "globex" => %{rate: 12.5, burst: 10}
               }
             })
  end

  test "the admission keys map to core's: per ip, node, sources and a tenant's bytes, body and queue" do
    path =
      tmp_config("""
      rate_limits:
        per_ip: {rate: 20, burst: 40}
        node: {rate: 5000.5, burst: "10000"}
        sources:
          default: {bytes_per_second: 50000000, burst_bytes: 8000000}
        default: {rate: 5, burst: 5, max_queue: 100}
        tenants:
          acme:
            rate: 100
            burst: 200
            bytes_per_second: 1000000.5
            burst_bytes: 2000000
            max_body_bytes: 1000000
            max_queue: 50
            max_queue_bytes: 4000000
      """)

    rate_limits = Config.load!(path: path, env: %{}).config.rate_limits

    assert rate_limits ==
             Map.merge(%Ankusa.Config{}.rate_limits, %{
               per_ip: %{rate: 20, burst: 40},
               node: %{rate: 5000.5, burst: 10_000},
               sources: %{default: %{bytes_per_second: 50_000_000, burst_bytes: 8_000_000}},
               default: %{rate: 5, burst: 5, max_queue: 100},
               tenants: %{
                 "acme" => %{
                   rate: 100,
                   burst: 200,
                   bytes_per_second: 1_000_000.5,
                   burst_bytes: 2_000_000,
                   max_body_bytes: 1_000_000,
                   max_queue: 50,
                   max_queue_bytes: 4_000_000
                 }
               }
             })
  end

  test "a limit's quota maps to core's: an atom period and integer counts, on the default and a tenant" do
    path =
      tmp_config("""
      rate_limits:
        default: {rate: 5, burst: 5, quota: {period: month, hooks: 100}}
        tenants:
          acme: {rate: 100, burst: 200, quota: {period: day, hooks: "50000", bytes: 5000000000}}
          globex: {rate: 10, burst: 10, quota: {period: manual, bytes: "${GLOBEX_BYTES}"}}
          initech: {rate: 10, burst: 10, quota: null}
      """)

    rate_limits = Config.load!(path: path, env: %{"GLOBEX_BYTES" => "1000000"}).config.rate_limits

    assert rate_limits.default == %{rate: 5, burst: 5, quota: %{period: :month, hooks: 100}}

    assert rate_limits.tenants == %{
             "acme" => %{
               rate: 100,
               burst: 200,
               quota: %{period: :day, hooks: 50_000, bytes: 5_000_000_000}
             },
             "globex" => %{rate: 10, burst: 10, quota: %{period: :manual, bytes: 1_000_000}},
             "initech" => %{rate: 10, burst: 10}
           }
  end

  test "a bad quota names rate_limits.<…>.quota, and core's rules come back as core's message" do
    for {yaml, message} <- [
          {"rate_limits: {default: {rate: 1, burst: 1, quota: 5}}",
           "rate_limits.default.quota: expected a mapping, got 5"},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {per: day, hooks: 3}}}",
           ~s(rate_limits.default.quota: unknown key "per")},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {period: week, hooks: 3}}}",
           ~s(rate_limits.default.quota.period: unknown value "week"; expected one of day, month, manual)},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, quota: {period: day, hooks: lots}}}}",
           ~s(rate_limits.tenants.acme.quota.hooks: expected an integer, got "lots")},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, quota: {period: day, bytes: 1.5}}}}",
           "rate_limits.tenants.acme.quota.bytes: expected an integer, got 1.5"},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {period: day}}}",
           "rate_limits.default.quota needs at least one of hooks and bytes"},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {hooks: 3}}}",
           "rate_limits.default.quota.period must be one of day, month, manual, got nil"},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {}}}",
           "rate_limits.default.quota.period must be one of day, month, manual, got nil"},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, quota: {period: month, hooks: 0}}}}",
           "rate_limits.tenants.acme.quota.hooks must be an integer of at least 1, got 0"},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {period: month, bytes: 0}}}",
           "rate_limits.default.quota.bytes must be an integer of at least 1, got 0"},
          {"rate_limits: {per_ip: {rate: 1, burst: 1, quota: {period: day, hooks: 1}}}",
           ~s(rate_limits.per_ip: unknown key "quota")},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {period: day, hooks: 1, on_exceed: hold}}}",
           ~s(rate_limits.default.quota.on_exceed: unknown value "hold"; expected one of reject, quarantine)},
          {"rate_limits: {default: {rate: 1, burst: 1, quota: {period: day, hooks: 1, warn_percent: 0}}}",
           "rate_limits.default.quota.warn_percent must be an integer from 1 to 99, got 0"},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, quota: {period: day, hooks: 1, warn_percent: half}}}}",
           ~s(rate_limits.tenants.acme.quota.warn_percent: expected an integer, got "half")},
          {"""
           wal: {type: none}
           rate_limits: {tenants: {acme: {rate: 1, burst: 1, quota: {period: day, hooks: 1, on_exceed: quarantine}}}}
           """,
           "rate_limits.tenants.acme.quota.on_exceed: quarantine needs wal.type disk or dual"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "a quota's on_exceed maps to core's atom, and is left out when unset" do
    path =
      tmp_config("""
      rate_limits:
        default: {rate: 5, burst: 5, quota: {period: day, hooks: 3, on_exceed: reject}}
        tenants:
          acme: {rate: 5, burst: 5, quota: {period: month, hooks: 100, on_exceed: quarantine}, hold: {max_hooks: 2}}
          globex: {rate: 5, burst: 5, quota: {period: day, hooks: 3, warn_percent: 90}}
      """)

    rate_limits = Config.load!(path: path, env: %{}).config.rate_limits

    assert rate_limits.default.quota == %{period: :day, hooks: 3, on_exceed: :reject}

    assert rate_limits.tenants["acme"].quota == %{
             period: :month,
             hooks: 100,
             on_exceed: :quarantine
           }

    assert rate_limits.tenants["globex"].quota == %{period: :day, hooks: 3, warn_percent: 90}
  end

  test "a quota loads under rate_limits.scope: fleet, where the fleet store counts it" do
    path =
      tmp_config("""
      rate_limits: {scope: fleet, default: {rate: 1, burst: 1, quota: {period: day, hooks: 1}}}
      fleet: {store: {url: "redis://redis:6379"}}
      """)

    rate_limits = Config.load!(path: path, env: %{}).config.rate_limits

    assert rate_limits.scope == :fleet
    assert rate_limits.default.quota == %{period: :day, hooks: 1}
  end

  test "a limit's hold maps to core's: integer keys and a number rate, on the default and a tenant" do
    path =
      tmp_config("""
      rate_limits:
        default: {rate: 5, burst: 5, hold: {max_hooks: 5}}
        tenants:
          acme: {rate: 100, burst: 200, hold: {max_hooks: "1000", max_bytes: 1000000, days: 30, rate: 2.5, burst: 7}}
          globex: {rate: 10, burst: 10, hold: {days: "${GLOBEX_DAYS}"}, quota: {period: day, hooks: 3}}
          initech: {rate: 10, burst: 10, hold: null}
          umbrella: {rate: 10, burst: 10, hold: {}}
      """)

    rate_limits = Config.load!(path: path, env: %{"GLOBEX_DAYS" => "7"}).config.rate_limits

    assert rate_limits.default == %{rate: 5, burst: 5, hold: %{max_hooks: 5}}

    assert rate_limits.tenants == %{
             "acme" => %{
               rate: 100,
               burst: 200,
               hold: %{max_hooks: 1000, max_bytes: 1_000_000, days: 30, rate: 2.5, burst: 7}
             },
             "globex" => %{
               rate: 10,
               burst: 10,
               hold: %{days: 7},
               quota: %{period: :day, hooks: 3}
             },
             "initech" => %{rate: 10, burst: 10},
             "umbrella" => %{rate: 10, burst: 10, hold: %{}}
           }
  end

  test "a bad hold names rate_limits.<…>.hold, and core's ranges come back as core's message" do
    for {yaml, message} <- [
          {"rate_limits: {default: {rate: 1, burst: 1, hold: 5}}",
           "rate_limits.default.hold: expected a mapping, got 5"},
          {"rate_limits: {default: {rate: 1, burst: 1, hold: {max: 3}}}",
           ~s(rate_limits.default.hold: unknown key "max")},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, hold: {days: week}}}}",
           ~s(rate_limits.tenants.acme.hold.days: expected an integer, got "week")},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, hold: {max_bytes: 1.5}}}}",
           "rate_limits.tenants.acme.hold.max_bytes: expected an integer, got 1.5"},
          {"rate_limits: {default: {rate: 1, burst: 1, hold: {rate: fast}}}",
           ~s(rate_limits.default.hold.rate: expected a number, got "fast")},
          {"rate_limits: {per_ip: {rate: 1, burst: 1, hold: {max_hooks: 1}}}",
           ~s(rate_limits.per_ip: unknown key "hold")},
          {"rate_limits: {default: {rate: 1, burst: 1, hold: {days: 0}}}",
           "rate_limits.default.hold.days must be an integer from 1 to 365, got 0"},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, hold: {rate: 0}}}}",
           "rate_limits.tenants.acme.hold.rate must be a positive number, got 0"},
          {"rate_limits: {default: {rate: 1, burst: 1, hold: {burst: 0}}}",
           "rate_limits.default.hold.burst must be an integer of at least 1, got 0"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "sources.default: absent keeps core's 100 MB/s, null switches the ceiling off" do
    absent = tmp_config("rate_limits: {per_ip: {rate: 1, burst: 1}}\n")

    assert Config.load!(path: absent, env: %{}).config.rate_limits.sources ==
             %{default: %{bytes_per_second: 100_000_000}}

    off = tmp_config("rate_limits: {sources: {default: null}}\n")
    assert Config.load!(path: off, env: %{}).config.rate_limits.sources == %{default: nil}
  end

  test "no rate_limits section means what core defaults to" do
    path = tmp_config("http: {port: 4000}\n")

    assert Config.load!(path: path, env: %{}).config.rate_limits ==
             %Ankusa.Config{}.rate_limits
  end

  test "a bad rate limit names the key, and core's ranges come back as core's message" do
    for {yaml, message} <- [
          {"rate_limits: {defaults: {rate: 1, burst: 1}}",
           ~s(rate_limits: unknown key "defaults")},
          {"rate_limits: {tenants: {acme: {rate: 1}}}",
           ~s(rate_limits.tenants.acme: missing required key "burst")},
          {"rate_limits: {tenants: {acme: {rate: fast, burst: 1}}}",
           ~s(rate_limits.tenants.acme.rate: expected a number, got "fast")},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, per: s}}}",
           ~s(rate_limits.tenants.acme: unknown key "per")},
          {"rate_limits: {tenants: [acme]}",
           ~s(rate_limits.tenants: expected a mapping of tenant id to limit, got ["acme"])},
          {"rate_limits: {default: {rate: 0, burst: 1}}",
           "rate_limits.default.rate must be a number greater than 0, got 0"},
          {"rate_limits: {per_ip: {rate: 1}}",
           ~s(rate_limits.per_ip: missing required key "burst")},
          {"rate_limits: {per_ip: {rate: 1, burst: 1, max_queue: 1}}",
           ~s(rate_limits.per_ip: unknown key "max_queue")},
          {"rate_limits: {node: {rate: 0, burst: 1}}",
           "rate_limits.node.rate must be a number greater than 0, got 0"},
          {"rate_limits: {sources: {other: {bytes_per_second: 1}}}",
           ~s(rate_limits.sources: unknown key "other")},
          {"rate_limits: {sources: {default: {burst_bytes: 5}}}",
           ~s(rate_limits.sources.default: missing required key "bytes_per_second")},
          {"rate_limits: {sources: {default: {bytes_per_second: fast}}}",
           ~s(rate_limits.sources.default.bytes_per_second: expected a number, got "fast")},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, max_queue: lots}}}",
           ~s(rate_limits.tenants.acme.max_queue: expected an integer, got "lots")},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, max_queue: 0}}}",
           "rate_limits.tenants.acme.max_queue must be an integer of at least 1, got 0"},
          {"rate_limits: {tenants: {acme: {rate: 1, burst: 1, max_body_bytes: 99999999}}}",
           "rate_limits.tenants.acme.max_body_bytes must be an integer of at least 1 and at " <>
             "most the instance's max_body_bytes (8000000), got 99999999"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "dispatch.tenants maps to core's: default merges over the built-in, a tenant id overrides" do
    path =
      tmp_config("""
      dispatch:
        sink_concurrency: 4
        tenants:
          default: {max_inflight: 512}
          acme: {concurrency: "24", max_inflight_bytes: 1000000}
          globex:
      """)

    dispatch = Config.load!(path: path, env: %{}).config.dispatch

    assert dispatch.sink_concurrency == 4

    assert dispatch.tenants == %{
             :default => %{max_inflight: 512, max_inflight_bytes: 33_554_432, concurrency: 16},
             "acme" => %{concurrency: 24, max_inflight_bytes: 1_000_000},
             "globex" => %{}
           }
  end

  test "no dispatch.tenants means what core defaults to" do
    path = tmp_config("dispatch: {batch: 64}\n")

    assert Config.load!(path: path, env: %{}).config.dispatch.tenants ==
             %Ankusa.Config{}.dispatch.tenants
  end

  test "dispatch.sink_concurrency: absent keeps core's 8, null switches the per-sink cap off" do
    absent = tmp_config("dispatch: {batch: 64}\n")
    assert Config.load!(path: absent, env: %{}).config.dispatch.sink_concurrency == 8

    off = tmp_config("dispatch: {sink_concurrency: null}\n")
    assert Config.load!(path: off, env: %{}).config.dispatch.sink_concurrency == nil
  end

  test "a bad dispatch.tenants names the key, and core's ranges come back as core's message" do
    for {yaml, message} <- [
          {"dispatch: {tenants: [acme]}",
           ~s(dispatch.tenants: expected a mapping of tenant id to limits, got ["acme"])},
          {"dispatch: {tenants: {acme: {max_inflight: lots}}}",
           ~s(dispatch.tenants.acme.max_inflight: expected an integer, got "lots")},
          {"dispatch: {tenants: {acme: {inflight: 1}}}",
           ~s(dispatch.tenants.acme: unknown key "inflight")},
          {"dispatch: {tenants: {acme: {concurrency: 0}}}",
           ~s(dispatch.tenants["acme"].concurrency must be a positive integer, got 0)},
          {"dispatch: {tenants: {default: {max_inflight_bytes: -5}}}",
           "dispatch.tenants.default.max_inflight_bytes must be a positive integer, got -5"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "a quarantine section maps to core's quarantine config" do
    path =
      tmp_config(
        "quarantine: {burst: 5, rate: 0.5, max_bytes: 1024, hold_total_bytes: 4096, " <>
          "hold_max_hooks: 3, hold_max_bytes: 512, hold_rate: 2.5, hold_burst: 7}\n"
      )

    assert Config.load!(path: path, env: %{}).config.quarantine ==
             %{
               burst: 5,
               rate: 0.5,
               max_bytes: 1024,
               retention_days: 14,
               hold_total_bytes: 4096,
               hold_max_hooks: 3,
               hold_max_bytes: 512,
               hold_rate: 2.5,
               hold_burst: 7
             }
  end

  test "an egress.pools section maps to core's egress.pools config" do
    path =
      tmp_config("""
      egress:
        allow_cidrs: ["10.0.0.0/8"]
        pools: {pool_size: 4, pool_count: 2, pool_timeout: 1500, max_pools: 10, max_pools_per_tenant: 3, protocols: [http1]}
      """)

    egress = Config.load!(path: path, env: %{}).config.egress
    pools = egress.pools
    assert pools.pool_size == 4
    assert pools.pool_count == 2
    assert pools.pool_timeout == 1_500
    assert {pools.max_pools, pools.max_pools_per_tenant} == {10, 3}
    assert pools.protocols == [:http1]
    # What the section leaves out keeps core's default, and the policy beside it is intact.
    assert pools.pool_max_idle_ms == 60_000
    assert egress.allow_cidrs == ["10.0.0.0/8"]

    # A policy without `pools` leaves them at the defaults.
    path = tmp_config("egress: {allow_hosts: [hooks.example]}\n")

    assert %{pool_size: 32, max_pools: 1_024} =
             Config.load!(path: path, env: %{}).config.egress.pools
  end

  test "a bad egress.pools key names it, and core's ranges come back as core's message" do
    for {yaml, message} <- [
          {"egress: {pools: {pool_sizes: 1}}", ~s(egress.pools: unknown key "pool_sizes")},
          {"egress: {pools: {pool_size: big}}",
           ~s(egress.pools.pool_size: expected an integer, got "big")},
          {"egress: {pools: {pool_size: 0}}",
           "egress.pools.pool_size must be an integer from 1 to 1024, got 0"},
          {"egress: {pools: {pool_count: 65}}",
           "egress.pools.pool_count must be an integer from 1 to 64, got 65"},
          {"egress: {pools: {protocols: [http3]}}",
           "egress.pools.protocols: unknown value \"http3\"; expected one of http1, http2"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "a bad quarantine key names it, and core's ranges come back as core's message" do
    for {yaml, message} <- [
          {"quarantine: {max_byte: 1}", ~s(quarantine: unknown key "max_byte")},
          {"quarantine: {rate: slow}", ~s(quarantine.rate: expected a number, got "slow")},
          {"quarantine: {burst: 0}", "quarantine.burst must be a positive integer, got 0"},
          {"quarantine: {max_bytes: 0}",
           "quarantine.max_bytes must be a positive integer, got 0"},
          {"quarantine: {hold_max_hooks: lots}",
           ~s(quarantine.hold_max_hooks: expected an integer, got "lots")},
          {"quarantine: {hold_total_bytes: 0}",
           "quarantine.hold_total_bytes must be a positive integer, got 0"},
          {"quarantine: {hold_max_bytes: -1}",
           "quarantine.hold_max_bytes must be a positive integer, got -1"},
          {"quarantine: {hold_rate: fast}",
           ~s(quarantine.hold_rate: expected a number, got "fast")},
          {"quarantine: {hold_rate: 0}", "quarantine.hold_rate must be a positive number, got 0"},
          {"quarantine: {hold_burst: 0}",
           "quarantine.hold_burst must be a positive integer, got 0"},
          {"quarantine: {hold_burst: 1.5}", "quarantine.hold_burst: expected an integer, got 1.5"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  test "queue.rocksdb maps to core's queue.rocksdb, and what it leaves out keeps the default" do
    path =
      tmp_config("""
      queue:
        rocksdb:
          block_cache_bytes: 134217728
          bloom_bits_per_key: 14
          max_open_files: -1
          compaction_style: universal
          rate_limiter_bytes_per_sec: 52428800
          max_background_jobs: 8
          write_buffer_bytes: {index: 33554432, counters: 262144}
      """)

    assert %{dlq: dlq, rocksdb: rocksdb} = Config.load!(path: path, env: %{}).config.queue
    assert rocksdb.block_cache_bytes == 134_217_728
    assert rocksdb.bloom_bits_per_key == 14
    assert rocksdb.max_open_files == -1
    assert rocksdb.compaction_style == :universal
    assert rocksdb.rate_limiter_bytes_per_sec == 52_428_800
    assert rocksdb.max_background_jobs == 8
    assert rocksdb.write_buffer_bytes.index == 33_554_432
    assert rocksdb.write_buffer_bytes.counters == 262_144
    assert rocksdb.write_buffer_bytes.hooks == 67_108_864
    assert dlq == Ankusa.Config.new().queue.dlq

    assert Config.load!(path: tmp_config("node: {}\n"), env: %{}).config.queue ==
             Ankusa.Config.new().queue
  end

  test "queue.dlq takes a tenant's share of the DLQ" do
    path =
      tmp_config("""
      queue:
        dlq:
          max_rows: 100
          max_rows_per_tenant: 40
          max_bytes_per_tenant: 1073741824
      """)

    assert %{max_rows: 100, max_rows_per_tenant: 40, max_bytes_per_tenant: 1_073_741_824} =
             Config.load!(path: path, env: %{}).config.queue.dlq
  end

  test "queue.dlq.overflow_sink takes one sink of any type" do
    path =
      tmp_config("""
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      queue: {dlq: {max_rows_per_tenant: 5, overflow_sink: {type: log}}}
      """)

    dlq = Config.load!(path: path, env: %{}).config.queue.dlq
    assert dlq.max_rows_per_tenant == 5
    assert {Ankusa.Sink.Log, _opts} = dlq.overflow_sink

    assert Config.load!(path: tmp_config("node: {}\n"), env: %{}).config.queue.dlq.overflow_sink ==
             nil

    for {sink, module} <- [
          {"{type: http, url: \"https://dead.example/\", secret: whsec_YWJj}", Ankusa.Sink.Http},
          {"{type: rabbitmq, exchange: dead}", Ankusa.Sink.RabbitMQ},
          {"{type: kafka, brokers: [\"k:9092\"], topic: dead}", Ankusa.Sink.Kafka},
          {"{type: nats, servers: [\"n:4222\"], subject: dead}", Ankusa.Sink.NATS},
          {"{type: redis, url: \"redis://r:6379\", channel: dead}", Ankusa.Sink.Redis},
          {"{type: sqs, queue_url: \"https://sqs.us-east-1.amazonaws.com/1/dead\", region: us-east-1}",
           Ankusa.Sink.SQS},
          {"{type: google_pubsub, project: p, topic: dead}", Ankusa.Sink.GooglePubSub}
        ] do
      path = tmp_config("queue: {dlq: {overflow_sink: #{sink}}}\n")
      assert {^module, _opts} = Config.load!(path: path, env: %{}).config.queue.dlq.overflow_sink
    end
  end

  test "a bad queue.dlq.overflow_sink is refused, naming the key" do
    for {sink, message} <- [
          {"{type: log, filter: {tenant: acme}}",
           "queue.dlq.overflow_sink.filter: a filter selects hooks by their content " <>
             "and does not apply to the overflow sink"},
          {"{type: kafka, brokers: [\"k:9092\"], topic: \"dead.{{ tenant }}\"}",
           "queue.dlq.overflow_sink: templates are not supported on the overflow sink"},
          {"{type: kafka, brokers: [\"k:9092\"], topic: dead, ordered: true}",
           "queue.dlq.overflow_sink.ordered: the overflow sink belongs to no source " <>
             "and takes no ordering"},
          {"{type: log, topic: dead}", ~s(queue.dlq.overflow_sink: unknown key "topic")}
        ] do
      path = tmp_config("queue: {dlq: {overflow_sink: #{sink}}}\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end

    for {yaml, key} <- [
          {"queue: {dlq: {overflow_sink: [{type: log}]}}", "queue.dlq.overflow_sink"},
          {"queue: {dlq: {overflow: {type: log}}}", ~s(queue.dlq: unknown key "overflow")},
          {"queue: {dlq: {max_rows_per_tenant: many}}",
           ~s(queue.dlq.max_rows_per_tenant: expected an integer, got "many")},
          {"queue: {dlq: {max_bytes_per_tenant: 1.5}}", "queue.dlq.max_bytes_per_tenant"},
          {"queue: {dlq: {overflow_sink: {type: http, url: \"https://dead.example/\"}}}",
           "queue.dlq.overflow_sink: Sink.Http requires secret"},
          {"queue: {dlq: {overflow_sink: {type: http, url: \"http://dead.example/\", allow_unsigned: true}}}",
           "queue.dlq.overflow_sink.url: must be an https:// URL"}
        ] do
      error =
        assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml <> "\n"), env: %{}) end

      assert error.message =~ key
    end

    insecure =
      "egress: {allow_insecure_http: true}\n" <>
        "queue: {dlq: {overflow_sink: {type: http, url: \"http://dead.example/\", allow_unsigned: true}}}\n"

    assert {Ankusa.Sink.Http, opts} =
             Config.load!(path: tmp_config(insecure), env: %{}).config.queue.dlq.overflow_sink

    assert opts[:url] == "http://dead.example/"
  end

  test "the overflow sink's secret is never printed, and may come from secret_file" do
    path =
      tmp_config("""
      queue:
        dlq:
          overflow_sink: {type: http, url: "https://dead.example/letters", secret: whsec_c2VrcmV0LXNpbms=}
      """)

    printed = print_config(path)
    assert printed =~ "https://dead.example/letters"
    assert printed =~ "Ankusa.Sink.Http"
    refute printed =~ "whsec_c2VrcmV0LXNpbms="

    secret = tmp_config("whsec_ZmlsZS1zZWNyZXQ=\n")

    from_file =
      tmp_config("""
      queue:
        dlq:
          overflow_sink: {type: http, url: "https://dead.example/", secret_file: "#{secret}"}
      """)

    assert {Ankusa.Sink.Http, opts} =
             Config.load!(path: from_file, env: %{}).config.queue.dlq.overflow_sink

    assert opts[:secret] == "whsec_ZmlsZS1zZWNyZXQ="
  end

  test "a bad queue.rocksdb key names it, and core's ranges come back as core's message" do
    for {yaml, message} <- [
          {"queue: {rocks: {}}", ~s(queue: unknown key "rocks")},
          {"queue: {rocksdb: {bloom: 1}}", ~s(queue.rocksdb: unknown key "bloom")},
          {"queue: {rocksdb: {write_buffer_bytes: {blobs: 1}}}",
           ~s(queue.rocksdb.write_buffer_bytes: unknown key "blobs")},
          {"queue: {rocksdb: {max_open_files: many}}",
           ~s(queue.rocksdb.max_open_files: expected an integer, got "many")},
          {"queue: {rocksdb: {write_buffer_bytes: {hooks: big}}}",
           ~s(queue.rocksdb.write_buffer_bytes.hooks: expected an integer, got "big")},
          {"queue: {rocksdb: {compaction_style: fifo}}",
           ~s(queue.rocksdb.compaction_style: unknown value "fifo"; expected one of level, universal)},
          {"queue: {rocksdb: {bloom_bits_per_key: 99}}",
           "queue.rocksdb.bloom_bits_per_key must be 0 (off) or an integer from 1 to 32, got 99"},
          {"queue: {rocksdb: {write_buffer_bytes: {hooks: 1}}}",
           "queue.rocksdb.write_buffer_bytes.hooks must be an integer >= 65536, got 1"},
          {"queue: {dlq: {max_rows: 10, max_rows_per_tenant: 11}}",
           "queue.dlq.max_rows_per_tenant must be at most queue.dlq.max_rows, got 11"}
        ] do
      path = tmp_config(yaml <> "\n")
      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message == message
    end
  end

  # ── translation: storage ────────────────────────────────────────────────────

  test "storage.gcs.auth selects the token provider" do
    assert {Ankusa.Gateway.BlobStore.GCS, opts} = gcs_opts(%{auth: "metadata"})
    assert opts[:token_provider] == {AnkusaGatewayServer.GcpToken, :metadata, []}

    assert {Ankusa.Gateway.BlobStore.GCS, opts} =
             gcs_opts(%{auth: "token", token: "ya29.static"})

    assert opts[:token_provider] == {AnkusaGatewayServer.GcpToken, :static, ["ya29.static"]}

    assert {Ankusa.Gateway.BlobStore.GCS, opts} = gcs_opts(%{auth: "none"})
    refute Keyword.has_key?(opts, :token_provider)
  end

  test "auth: token without a token is rejected" do
    path = tmp_config(storage_gcs(%{auth: "token"}))

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(storage.gcs: missing required key "token")
  end

  # ── translation: sources ────────────────────────────────────────────────────

  test "sink and verifier options are translated, not passed through" do
    path =
      tmp_config("""
      sources:
        full:
          tenant: acme
          on_verify_failure: accept_flag
          verify: {type: standard_webhooks, secret: "whsec_YWJj", tolerance_seconds: 60}
          sinks:
            - {type: http, url: "https://sink.invalid/h", method: put, timeout_ms: 250,
               allow_unsigned: true, headers: {x-one: "1"}}
            - {type: rabbitmq, exchange: ankusa.full, idle_timeout_ms: 0}
            - {type: kafka, brokers: ["b:9092"], topic: t, ssl: true,
               sasl: {mechanism: scram_sha_512, username: u, password: p},
               idle_timeout_ms: 120000}
            - {type: nats, servers: "${NATS_SERVERS}", subject: "ankusa.full",
               inline_max_bytes: 4096, publish_timeout_ms: 250,
               auth: {username: nu, password: np}, idle_timeout_ms: 30000}
            - {type: redis, url: "redis://redis:6379", channel: ankusa.full,
               inline_max_bytes: 2048, publish_timeout_ms: 300, idle_timeout_ms: "60000"}
            - {type: sqs, queue_url: "https://sqs.us-east-1.amazonaws.com/1/h.fifo",
               region: us-east-1, message_group_id: g, max_message_bytes: 262144,
               batch_linger_ms: 5, batch_max_entries: 4, batch_max_bytes: 100000,
               batch_queue_max: 100, batch_queue_max_bytes: 1000000,
               batch_queue_tenant_max: 10, batch_max_inflight: "2"}
            - {type: google_pubsub, project: p, topic: t, ordering_key: k,
               max_message_bytes: 1000, batch: false}
      """)

    env = %{"NATS_SERVERS" => "n1:4222,n2:4222"}

    config = Config.load!(path: path, env: env).config
    {Ankusa.SourceStore.Static, store} = config.source_store
    source = Ankusa.Source.new("full", store[:sources]["full"])

    assert source.tenant_id == "acme"
    assert source.on_verify_failure == :accept_flag

    assert source.verifier ==
             {Ankusa.Verifier.Hmac,
              [scheme: :standard_webhooks, secret: "whsec_YWJj", tolerance: 60]}

    assert [
             {Ankusa.Sink.Http,
              [
                url: "https://sink.invalid/h",
                method: :put,
                headers: [{"x-one", "1"}],
                timeout_ms: 250,
                allow_unsigned: true
              ]},
             {Ankusa.Sink.RabbitMQ, [exchange: "ankusa.full", idle_timeout_ms: 0]},
             {Ankusa.Sink.Kafka, kafka},
             {Ankusa.Sink.NATS, nats},
             {Ankusa.Sink.Redis, redis},
             {Ankusa.Sink.SQS, sqs},
             {Ankusa.Sink.GooglePubSub, pubsub}
           ] = source.sinks

    assert kafka[:brokers] == ["b:9092"]
    assert kafka[:tls] == true
    assert kafka[:sasl] == {:scram_sha_512, "u", "p"}
    assert kafka[:idle_timeout_ms] == 120_000

    # The comma-separated env var form of `servers` too.
    assert nats[:servers] == ["n1:4222", "n2:4222"]
    assert nats[:subject] == "ankusa.full"
    assert nats[:inline_max_bytes] == 4096
    assert nats[:timeout_ms] == 250
    assert nats[:username] == "nu"
    assert nats[:password] == "np"
    assert nats[:idle_timeout_ms] == 30_000

    assert redis[:url] == "redis://redis:6379"
    assert redis[:channel] == "ankusa.full"
    assert redis[:inline_max_bytes] == 2048
    assert redis[:timeout_ms] == 300
    assert redis[:idle_timeout_ms] == 60_000

    assert sqs[:queue_url] == "https://sqs.us-east-1.amazonaws.com/1/h.fifo"
    assert sqs[:region] == "us-east-1"
    assert sqs[:message_group_id] == "g"
    assert sqs[:max_message_bytes] == 262_144
    assert sqs[:batch_linger_ms] == 5
    assert sqs[:batch_max_entries] == 4
    assert sqs[:batch_max_bytes] == 100_000
    assert sqs[:batch_queue_max] == 100
    assert sqs[:batch_queue_max_bytes] == 1_000_000
    assert sqs[:batch_queue_tenant_max] == 10
    assert sqs[:batch_max_inflight] == 2
    refute Keyword.has_key?(sqs, :batch)

    assert pubsub[:project] == "p"
    assert pubsub[:topic] == "t"
    assert pubsub[:ordering_key] == "k"
    assert pubsub[:max_message_bytes] == 1000
    assert pubsub[:batch] == false
    refute Keyword.has_key?(pubsub, :batch_linger_ms)
    assert pubsub[:token_provider] == {AnkusaGatewayServer.GcpToken, :metadata, []}
  end

  test "ordered and ordering_key (ADR 0004) are translated on every queue and HTTP sink" do
    path =
      tmp_config("""
      sources:
        lanes:
          sinks:
            - {type: http, url: "https://sink.invalid/h", allow_unsigned: true,
               ordered: true, ordering_key: {header: X-Entity-Id}}
            - {type: kafka, brokers: ["b:9092"], topic: t, ordered: true,
               ordering_key: {json: data.object.customer}}
            - {type: sqs, queue_url: "https://sqs.us-east-1.amazonaws.com/1/h.fifo",
               region: us-east-1, ordered: true}
            - {type: google_pubsub, project: p, topic: t, ordered: true,
               ordering_key: {header: x-entity-id}}
            - {type: rabbitmq, exchange: e, ordered: true}
            - {type: nats, servers: ["n:4222"], subject: s, ordered: true}
            - {type: redis, url: "redis://redis:6379", channel: c, ordered: true}
            - {type: redis, url: "redis://redis:6379", channel: c, ordered: false}
      """)

    config = Config.load!(path: path, env: %{}).config
    {Ankusa.SourceStore.Static, store} = config.source_store
    source = Ankusa.Source.new("lanes", store[:sources]["lanes"])

    assert source.ordering == [
             {:ordered, {:header, "x-entity-id"}},
             {:ordered, {:json, ["data", "object", "customer"]}},
             {:ordered, nil},
             {:ordered, {:header, "x-entity-id"}},
             {:ordered, nil},
             {:ordered, nil},
             {:ordered, nil},
             nil
           ]

    # The sinks are handed neither option.
    for {_mod, opts} <- source.sinks do
      refute Keyword.has_key?(opts, :ordered)
      refute Keyword.has_key?(opts, :ordering_key)
    end
  end

  test "ordered / ordering_key: every rejected form names its path" do
    for {sink, message} <- [
          {~s({type: http, url: "https://sink.invalid/h", allow_unsigned: true, ordered: "yes"}),
           "ordered"},
          {~s({type: kafka, brokers: ["b:9092"], topic: t, ordered: true, ordering_key: {header: a, json: b}}),
           "set exactly one of header, json"},
          {~s({type: kafka, brokers: ["b:9092"], topic: t, ordered: true, ordering_key: {other: a}}),
           "unknown key"},
          {~s({type: kafka, brokers: ["b:9092"], topic: t, ordered: true, ordering_key: plain}),
           "ordering_key must be"},
          {~s({type: kafka, brokers: ["b:9092"], topic: t, ordering_key: {header: a}}),
           "needs ordered: true"},
          {~s({type: sqs, queue_url: "https://sqs.us-east-1.amazonaws.com/1/h", region: us-east-1, ordered: true}),
           "FIFO queue"},
          {~s({type: google_pubsub, project: p, topic: t, ordered: true, ordering_key: plain}),
           "ordering_key must be"}
        ] do
      path = tmp_config("sources:\n  a:\n    sinks: [#{sink}]\n")

      error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
      assert error.message =~ "sources.a", sink
      assert error.message =~ message, sink
    end
  end

  test "an unordered google_pubsub sink keeps its plain ordering_key string" do
    path =
      tmp_config("""
      sources:
        a:
          sinks: [{type: google_pubsub, project: p, topic: t, ordering_key: stripe}]
      """)

    config = Config.load!(path: path, env: %{}).config
    {Ankusa.SourceStore.Static, store} = config.source_store
    source = Ankusa.Source.new("a", store[:sources]["a"])

    assert source.ordering == nil
    assert [{Ankusa.Sink.GooglePubSub, opts}] = source.sinks
    assert opts[:ordering_key] == "stripe"
  end

  test "a batch option out of range fails at load, naming the sink and the key" do
    sqs = "type: sqs, queue_url: \"https://sqs.us-east-1.amazonaws.com/1/h\", region: us-east-1"
    pubsub = "type: google_pubsub, project: p, topic: t, auth: none"

    for {sink, option, message} <- [
          {sqs, "batch_max_entries: 11", ":batch_max_entries must be an integer from 1 to 10"},
          {sqs, "batch_max_bytes: 2000000",
           ":batch_max_bytes must be an integer from 1 to 1048576"},
          {sqs, "batch_linger_ms: 0", ":batch_linger_ms must be an integer from 1 to 60000"},
          {sqs, "batch_queue_max: 0", ":batch_queue_max must be an integer from 1 to"},
          {sqs, "batch_queue_max_bytes: 0",
           ":batch_queue_max_bytes must be an integer from 1 to"},
          {sqs, "batch_queue_tenant_max: 0",
           ":batch_queue_tenant_max must be an integer from 1 to"},
          {sqs, "batch_max_inflight: 0", ":batch_max_inflight must be an integer from 1 to 1024"},
          {pubsub, "batch_max_entries: 1001",
           ":batch_max_entries must be an integer from 1 to 1000"},
          {pubsub, "batch_max_bytes: 7500001",
           ":batch_max_bytes must be an integer from 1 to 7500000"}
        ] do
      yaml = """
      sources:
        a:
          verify: {type: none}
          sinks: [{#{sink}, #{option}}]
      """

      error = assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml), env: %{}) end
      assert error.message =~ "sources.a.sinks[0]: " <> message, error.message
    end

    yaml = """
    sources:
      a:
        verify: {type: none}
        sinks: [{type: sqs, queue_url: "https://sqs.us-east-1.amazonaws.com/1/h", region: us-east-1, batch: "no"}]
    """

    error = assert_raise ConfigError, fn -> Config.load!(path: tmp_config(yaml), env: %{}) end
    assert error.message =~ "sources.a.sinks[0].batch"
  end

  test "an sqs sink requires queue_url and names an unknown key" do
    path =
      tmp_config("""
      sources:
        a:
          sinks: [{type: sqs, region: us-east-1}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.a.sinks[0]"
    assert error.message =~ "queue_url"

    path =
      tmp_config("""
      sources:
        a:
          sinks: [{type: sqs, queue_url: "https://sqs.us-east-1.amazonaws.com/1/h", region: us-east-1, queue: x}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(unknown key "queue")
  end

  test "a google_pubsub sink requires project and topic, and auth: token requires a token" do
    path =
      tmp_config("""
      sources:
        a:
          sinks: [{type: google_pubsub, project: p}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(sources.a.sinks[0]: missing required key "topic")

    path =
      tmp_config("""
      sources:
        a:
          sinks: [{type: google_pubsub, project: p, topic: t, auth: token}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message == ~s(sources.a.sinks[0]: missing required key "token")
  end

  test "a NATS auth block takes exactly one scheme, and only whole ones" do
    assert {Ankusa.Sink.NATS, opts} = nats_opts("")
    refute Keyword.has_key?(opts, :username)

    assert {Ankusa.Sink.NATS, opts} = nats_opts("auth: {token: t0ken}")
    assert opts[:token] == "t0ken"

    # Operator mode: a seed signs the server's nonce, the jwt vouches for the
    # account. gnat needs both.
    assert {Ankusa.Sink.NATS, opts} = nats_opts("auth: {nkey_seed: SUAseed, jwt: eyJacc}")
    assert opts[:nkey_seed] == "SUAseed"
    assert opts[:jwt] == "eyJacc"

    error = nats_error("auth: {token: t0ken, username: u, password: p}")
    assert error.message =~ "sources.a.sinks[0].auth"
    assert error.message =~ "username/password, token are mutually exclusive"

    assert nats_error("auth: {username: u}").message ==
             "sources.a.sinks[0].auth: username and password go together"

    assert nats_error("auth: {jwt: eyJacc}").message ==
             "sources.a.sinks[0].auth: jwt requires nkey_seed"
  end

  # The seed is the private key half of the pair; it must not print. The jwt
  # beside it is a signed, public statement about the account, so it stays.
  test "a NATS nkey_seed does not survive printing the config" do
    printed = print_config(tmp_config(nats_sink("auth: {nkey_seed: SUAseed, jwt: eyJacc}")))

    refute printed =~ "SUAseed"
    refute printed =~ "eyJacc"
    assert printed =~ "[REDACTED]"
  end

  test "named hmac schemes shopify and slack resolve to the engine preset" do
    path =
      tmp_config("""
      sources:
        shop:
          verify: {type: shopify, secret: "shpss_abc"}
          sinks: [{type: log}]
        slack:
          verify: {type: slack, secret: "slack-secret", tolerance_seconds: 30}
          sinks: [{type: log}]
      """)

    config = Config.load!(path: path, env: %{}).config

    assert source_from(config, "shop").verifier ==
             {Ankusa.Verifier.Hmac, [scheme: :shopify, secret: "shpss_abc"]}

    assert source_from(config, "slack").verifier ==
             {Ankusa.Verifier.Hmac, [scheme: :slack, secret: "slack-secret", tolerance: 30]}
  end

  test "tolerance range: 0..3600 loads, 3601 and negatives are a config error naming the key" do
    load = fn type, seconds ->
      path =
        tmp_config("""
        sources:
          signed:
            verify: {type: #{type}, secret: "whsec_YWJj", tolerance_seconds: #{seconds}}
            sinks: [{type: log}]
        """)

      Config.load!(path: path, env: %{})
    end

    for seconds <- [0, 300, 3600] do
      config = load.("stripe", seconds).config
      assert {Ankusa.Verifier.Hmac, opts} = source_from(config, "signed").verifier
      assert opts[:tolerance] == seconds
    end

    for type <- ~w(stripe standard_webhooks slack), seconds <- [3601, 86_400, -1] do
      error = assert_raise ConfigError, fn -> load.(type, seconds) end

      assert error.message ==
               "sources.signed.verify.tolerance_seconds: must be between 0 and 3600 seconds, " <>
                 "got #{seconds}"
    end

    # The same bound for an inline `hmac` scheme, and a string that parses past it.
    path =
      tmp_config("""
      sources:
        signed:
          verify:
            type: hmac
            secret: "k"
            signature_header: "X-Sig"
            tolerance_seconds: "3601"
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "sources.signed.verify.tolerance_seconds: must be between 0 and 3600"
  end

  test "type hmac builds an inline scheme from the descriptor keys" do
    path =
      tmp_config("""
      sources:
        custom:
          verify:
            type: hmac
            secret: "custom-secret"
            signature_header: "X-Custom-Sig"
            sig_prefix: "sha256="
            signed: "{body}"
            hash: sha256
            encoding: hex
            tolerance_seconds: 120
          sinks: [{type: log}]
      """)

    config = Config.load!(path: path, env: %{}).config

    assert declared(source_from(config, "custom").verifier) ==
             {Ankusa.Verifier.Hmac,
              [
                scheme: %Ankusa.Verifier.Hmac.Scheme{
                  signature_header: "X-Custom-Sig",
                  parse: :whole,
                  sig_prefix: "sha256=",
                  sig_key: nil,
                  version: nil,
                  signed: "{body}",
                  hash: :sha256,
                  encoding: :hex,
                  secret_decode: :raw,
                  timestamp: nil
                },
                secret: "custom-secret",
                tolerance: 120
              ]}
  end

  test "type hmac maps timestamp_header and rejects a bad enum" do
    path =
      tmp_config("""
      sources:
        custom:
          verify:
            type: hmac
            secret: "custom-secret"
            signature_header: "X-Custom-Sig"
            timestamp_header: "X-Timestamp"
            signed: "{body}.{ts}"
          sinks: [{type: log}]
      """)

    config = Config.load!(path: path, env: %{}).config

    assert {Ankusa.Verifier.Hmac, opts} = source_from(config, "custom").verifier
    assert opts[:scheme].timestamp == {:header, "X-Timestamp"}
    assert opts[:scheme].signed == "{body}.{ts}"

    bad =
      tmp_config("""
      sources:
        custom:
          verify:
            type: hmac
            secret: "custom-secret"
            signature_header: "X-Custom-Sig"
            parse: bogus
          sinks: [{type: log}]
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: bad, env: %{}) end
    assert error.message =~ ~s(sources.custom.verify.parse: unknown value "bogus")
  end

  # ── asymmetric, token and client-certificate verifiers ─────────────────────

  @asym_pub "whpk_11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="
  @asym_other_pub "whpk_PUAXw+hDiVqStwqnTRt+vJyYLM8uxJaMwM1V8Sr0Zgw="

  defp verify_yaml(verify, extra) do
    tmp_config("""
    #{extra}
    sources:
      x:
        verify: #{verify}
        sinks: [{type: log}]
    """)
  end

  defp verifier_of(verify, env \\ %{}, extra \\ "") do
    config = Config.load!(path: verify_yaml(verify, extra), env: env).config
    source_from(config, "x").verifier
  end

  # The options the config declares: `Ankusa.Source.new/2` adds what a verifier
  # derives from them once (`Ankusa.Verifier.prepare/1`, under `:prepared`).
  defp declared({mod, opts}),
    do: {mod, Keyword.take(opts, [:scheme, :secret, :public_key, :tolerance])}

  defp verify_error(verify, env \\ %{}, extra \\ "") do
    error =
      assert_raise ConfigError, fn ->
        Config.load!(path: verify_yaml(verify, extra), env: env)
      end

    error.message
  end

  test "type standard_webhooks_asym takes a public key or a rotation list, and names a bad one" do
    assert declared(
             verifier_of(
               ~s({type: standard_webhooks_asym, public_key: "#{@asym_pub}", tolerance_seconds: 60})
             )
           ) ==
             {Ankusa.Verifier.Asymmetric,
              [scheme: :standard_webhooks_asym, public_key: @asym_pub, tolerance: 60]}

    assert declared(
             verifier_of(
               ~s({type: standard_webhooks_asym, public_key: ["#{@asym_pub}", "#{@asym_other_pub}"]})
             )
           ) ==
             {Ankusa.Verifier.Asymmetric,
              [scheme: :standard_webhooks_asym, public_key: [@asym_pub, @asym_other_pub]]}

    assert declared(
             verifier_of(~s({type: standard_webhooks_asym, public_key: "${PUB}"}), %{
               "PUB" => @asym_pub
             })
           ) ==
             {Ankusa.Verifier.Asymmetric,
              [scheme: :standard_webhooks_asym, public_key: @asym_pub]}

    assert verify_error("{type: standard_webhooks_asym}") ==
             ~s(sources.x.verify: missing required key "public_key")

    assert verify_error(~s({type: standard_webhooks_asym, public_key: ""})) ==
             "sources.x.verify.public_key: must not be empty"

    assert verify_error("{type: standard_webhooks_asym, public_key: nope}") =~
             "sources.x.verify.public_key: not a public key for the scheme's algorithm"

    assert verify_error(~s({type: standard_webhooks_asym, public_key: ["#{@asym_pub}", nope]})) =~
             "sources.x.verify.public_key[1]: not a public key for the scheme's algorithm"

    assert verify_error(~s({type: standard_webhooks_asym, public_key: "#{@asym_pub}", secret: k})) ==
             ~s(sources.x.verify: unknown key "secret")

    assert verify_error(
             ~s({type: standard_webhooks_asym, public_key: "#{@asym_pub}", tolerance_seconds: 3601})
           ) ==
             "sources.x.verify.tolerance_seconds: must be between 0 and 3600 seconds, got 3601"
  end

  test "type asymmetric builds an inline scheme, and checks each key against its algorithm" do
    assert {Ankusa.Verifier.Asymmetric, opts} =
             verifier_of(
               ~s({type: asymmetric, public_key: "#{@asym_pub}", signature_header: "X-Sig", ) <>
                 ~s(sig_prefix: "ed25519=", encoding: hex, timestamp_header: "X-Ts", ) <>
                 ~s(signed: "{ts}.{body}", tolerance_seconds: 120})
             )

    assert opts[:public_key] == @asym_pub
    assert opts[:tolerance] == 120

    assert opts[:scheme] == %Ankusa.Verifier.Asymmetric.Scheme{
             signature_header: "X-Sig",
             parse: :whole,
             sig_prefix: "ed25519=",
             signed: "{ts}.{body}",
             algorithm: :ed25519,
             encoding: :hex,
             timestamp: {:header, "X-Ts"}
           }

    rsa = :public_key.generate_key({:rsa, 2048, 65_537})
    {:RSAPrivateKey, _, n, e, _, _, _, _, _, _, _} = rsa

    pem =
      [:public_key.pem_entry_encode(:SubjectPublicKeyInfo, {:RSAPublicKey, n, e})]
      |> :public_key.pem_encode()
      |> JSON.encode!()

    assert {Ankusa.Verifier.Asymmetric, rsa_opts} =
             verifier_of(
               "{type: asymmetric, algorithm: rsa_sha256, signature_header: X-Sig, public_key: #{pem}}"
             )

    assert rsa_opts[:scheme].algorithm == :rsa_sha256
    assert rsa_opts[:scheme].encoding == :base64

    # The default algorithm is ed25519: an RSA key under it is named, not loaded.
    assert verify_error("{type: asymmetric, signature_header: X-Sig, public_key: #{pem}}") =~
             "sources.x.verify.public_key: not a public key for the scheme's algorithm"

    assert verify_error(
             ~s({type: asymmetric, signature_header: X-Sig, public_key: "#{@asym_pub}", algorithm: dsa})
           ) =~
             ~s(sources.x.verify.algorithm: unknown value "dsa")

    assert verify_error(~s({type: asymmetric, public_key: "#{@asym_pub}"})) ==
             ~s(sources.x.verify: missing required key "signature_header")
  end

  test "type token: bearer by default, basic, a header or a query parameter, each secret named when wrong" do
    assert verifier_of("{type: token, secret: tok}") ==
             {Ankusa.Verifier.Token, [secret: "tok", location: :bearer]}

    assert verifier_of(~s({type: token, secret: "${TOKEN}"}), %{"TOKEN" => "from-env"}) ==
             {Ankusa.Verifier.Token, [secret: "from-env", location: :bearer]}

    assert verifier_of("{type: token, secret: [new, old]}") ==
             {Ankusa.Verifier.Token, [secret: ["new", "old"], location: :bearer]}

    assert verifier_of("{type: token, secret: \"svc:pw\", location: basic}") ==
             {Ankusa.Verifier.Token, [secret: "svc:pw", location: :basic]}

    assert verifier_of("{type: token, secret: tok, location: header, header: X-Hook}") ==
             {Ankusa.Verifier.Token, [secret: "tok", location: {:header, "X-Hook"}]}

    assert verifier_of("{type: token, secret: tok, location: query, param: token}") ==
             {Ankusa.Verifier.Token, [secret: "tok", location: {:query, "token"}]}

    assert verify_error("{type: token}") == ~s(sources.x.verify: missing required key "secret")

    assert verify_error(~s({type: token, secret: ""})) ==
             "sources.x.verify.secret: must not be empty"

    assert verify_error("{type: token, secret: [ok, \"\"]}") ==
             "sources.x.verify.secret[1]: must not be empty"

    assert verify_error("{type: token, secret: nocolon, location: basic}") ==
             "sources.x.verify.secret: a basic secret must be user:password"

    assert verify_error("{type: token, secret: tok, location: header}") ==
             ~s(sources.x.verify: missing required key "header")

    assert verify_error("{type: token, secret: tok, location: query}") ==
             ~s(sources.x.verify: missing required key "param")

    assert verify_error(~s({type: token, secret: tok, location: header, header: ""})) ==
             "sources.x.verify.header: must not be empty"

    assert verify_error("{type: token, secret: tok, header: X-Hook}") ==
             ~s(sources.x.verify: unknown key "header" for location "bearer")

    assert verify_error("{type: token, secret: tok, location: header, header: X, param: p}") ==
             ~s(sources.x.verify: unknown key "param" for location "header")

    assert verify_error("{type: token, secret: tok, location: cookie}") ==
             ~s(sources.x.verify.location: unknown value "cookie"; expected one of bearer, basic, header, query)

    assert verify_error("{type: token, secret: tok, tolerance_seconds: 5}") ==
             ~s(sources.x.verify: unknown key "tolerance_seconds")
  end

  describe "type client_cert" do
    @mtls "listener: {tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem, cacertfile: #{@tls_dir}/ca.pem, verify: verify_peer}}"

    test "pins fingerprints (normalised) and subjects, on a listener that asks for a certificate" do
      colons = String.duplicate("AB:", 31) <> "AB"
      normal = String.duplicate("ab", 32)

      assert verifier_of("{type: client_cert, fingerprints: [\"#{colons}\"]}", %{}, @mtls) ==
               {Ankusa.Verifier.ClientCert, [fingerprints: [normal]]}

      assert verifier_of("{type: client_cert, subjects: \"dns:a.example, cn:b\"}", %{}, @mtls) ==
               {Ankusa.Verifier.ClientCert, [subjects: ["dns:a.example", "cn:b"]]}

      assert verifier_of(
               "{type: client_cert, fingerprints: [#{normal}], subjects: [\"cn:b\"]}",
               %{},
               @mtls
             ) ==
               {Ankusa.Verifier.ClientCert, [fingerprints: [normal], subjects: ["cn:b"]]}
    end

    test "names a missing or malformed pin" do
      assert verify_error("{type: client_cert}", %{}, @mtls) ==
               ~s(sources.x.verify: client_cert needs "fingerprints" or "subjects")

      assert verify_error("{type: client_cert, fingerprints: [abc]}", %{}, @mtls) =~
               "sources.x.verify.fingerprints[0]: expected a SHA-256 fingerprint"

      assert verify_error("{type: client_cert, subjects: [\"cn:a\", bob]}", %{}, @mtls) =~
               "sources.x.verify.subjects[1]: expected dns:<name>, email:<address>"

      assert verify_error("{type: client_cert, subjects: [\"cn:a\"], secret: k}", %{}, @mtls) ==
               ~s(sources.x.verify: unknown key "secret")
    end

    test "refuses to load on a listener that never asks for a client certificate" do
      plain = verify_error("{type: client_cert, subjects: [\"cn:a\"]}")

      assert plain =~
               "source x: client_cert verification needs listener.tls with verify: verify_peer"

      tls =
        "listener: {tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem}}"

      assert verify_error("{type: client_cert, subjects: [\"cn:a\"]}", %{}, tls) =~
               "client_cert verification needs listener.tls with verify: verify_peer"
    end
  end

  test "/v1/config shows where a credential travels and which keys are pinned, never the credential or a public key" do
    mtls =
      "listener: {tls: {certfile: #{@tls_dir}/server.pem, keyfile: #{@tls_dir}/server-key.pem, cacertfile: #{@tls_dir}/ca.pem, verify: verify_peer}}"

    path =
      tmp_config("""
      #{mtls}
      sources:
        bearer: {verify: {type: token, secret: "tok-canary-1"}, sinks: [{type: log}]}
        header: {verify: {type: token, secret: "tok-canary-2", location: header, header: X-Hook}, sinks: [{type: log}]}
        query: {verify: {type: token, secret: "tok-canary-3", location: query, param: token}, sinks: [{type: log}]}
        asym: {verify: {type: standard_webhooks_asym, public_key: "#{@asym_pub}"}, sinks: [{type: log}]}
        cert: {verify: {type: client_cert, fingerprints: ["#{String.duplicate("ab", 32)}"], subjects: ["cn:ops"]}, sinks: [{type: log}]}
      """)

    printed = print_config(path)

    for canary <- ["tok-canary-1", "tok-canary-2", "tok-canary-3", @asym_pub] do
      refute printed =~ canary
    end

    sources = JSON.decode!(printed)["source_store"]["opts"]["sources"]
    opts = fn id -> sources[id]["verifier"]["opts"] end

    assert opts.("bearer") == %{"secret" => "[REDACTED]", "location" => "bearer"}
    assert opts.("header")["location"] == ~s({:header, "X-Hook"})
    assert opts.("header")["secret"] == "[REDACTED]"
    assert opts.("query")["location"] == ~s({:query, "token"})
    assert opts.("asym")["public_key"] == "[REDACTED]"

    assert opts.("cert") == %{
             "fingerprints" => [String.duplicate("ab", 32)],
             "subjects" => ["cn:ops"]
           }
  end

  test "routing tenant_path uses the tenant resolver" do
    path =
      tmp_config("""
      http: {routing: tenant_path, prefix: /hooks}
      rate_limits: {default: {rate: 50, burst: 100}}
      sources: {demo: {verify: {type: none}, trust_url_tenant: true, sinks: [{type: log}]}}
      """)

    assert Config.load!(path: path, env: %{}).config.route_resolver ==
             {Ankusa.RouteResolver.TenantPath, [prefix: ["hooks"]]}
  end

  test "routing tenant_path needs a finite rate_limits.default: the URL names the tenant" do
    path =
      tmp_config("""
      http: {routing: tenant_path}
      rate_limits: {tenants: {acme: {rate: 5, burst: 5}}}
      sources: {demo: {verify: {type: none}, trust_url_tenant: true, sinks: [{type: log}]}}
      """)

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "rate_limits.default is required with routing: tenant_path"
  end

  test "routing tenant_path refuses an unverified shared source unless it trusts the URL's tenant" do
    open =
      tmp_config("""
      http: {routing: tenant_path}
      rate_limits: {default: {rate: 50, burst: 100}}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    assert_raise ConfigError,
                 ~r/source demo is shared \(tenant_id "default"\) and has no verifier/,
                 fn -> Config.load!(path: open, env: %{}) end

    trusted =
      tmp_config("""
      http: {routing: tenant_path}
      rate_limits: {default: {rate: 50, burst: 100}}
      sources: {demo: {verify: {type: none}, trust_url_tenant: true, sinks: [{type: log}]}}
      """)

    config = Config.load!(path: trusted, env: %{}).config
    assert source_from(config, "demo").trust_url_tenant == true
  end

  # ── source_store ────────────────────────────────────────────────────────────

  test "source_store defaults to the static store" do
    path = tmp_config("sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}")
    config = Config.load!(path: path, env: %{}).config

    assert {Ankusa.SourceStore.Static, opts} = config.source_store
    assert Map.keys(opts[:sources]) == ["demo"]
  end

  test "source_store: persistent keeps the seeds and attaches the decoder" do
    path =
      tmp_config("""
      source_store: {type: persistent}
      sources:
        "acme.billing":
          verify: {type: hmac, secret: "s3cr3t", signature_header: X-Sig}
          sinks: [{type: log}]
      """)

    config = Config.load!(path: path, env: %{}).config

    assert {Ankusa.SourceStore.Persistent, opts} = config.source_store
    assert Map.has_key?(opts[:sources], "acme.billing")
    assert is_function(opts[:decoder], 2)
  end

  test "source_store: redis carries the URL, namespace, tick, seeds and decoder" do
    path =
      tmp_config("""
      source_store: {type: redis, url: "redis://cache:6379", namespace: "ankusa:sources", tick_ms: 5000, timeout_ms: 2000, load_timeout_ms: 90000}
      sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
      """)

    config = Config.load!(path: path, env: %{}).config

    assert {Ankusa.SourceStore.Redis, opts} = config.source_store
    assert opts[:url] == "redis://cache:6379"
    assert opts[:namespace] == "ankusa:sources"
    assert opts[:tick_ms] == 5000
    assert opts[:timeout_ms] == 2000
    assert opts[:load_timeout_ms] == 90_000
    assert Map.keys(opts[:sources]) == ["demo"]
    assert is_function(opts[:decoder], 2)
  end

  test "source_store: a URL alone, from the file or ANKUSA_SOURCE_STORE_URL, means redis" do
    path = tmp_config("source_store: {url: \"redis://cache:6379\"}")
    assert {Ankusa.SourceStore.Redis, _} = Config.load!(path: path, env: %{}).config.source_store

    path = tmp_config("sources: {}")
    env = %{"ANKUSA_SOURCE_STORE_URL" => "redis://from-env:6379"}

    assert {Ankusa.SourceStore.Redis, opts} =
             Config.load!(path: path, env: env).config.source_store

    assert opts[:url] == "redis://from-env:6379"
  end

  test "source_store: Redis keys on another type are an error, not dropped" do
    path = tmp_config("source_store: {type: persistent, url: \"redis://cache:6379\"}")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(source_store: "url" is only valid with type: redis)

    path = tmp_config("source_store: {type: static}")
    env = %{"ANKUSA_SOURCE_STORE_URL" => "redis://from-env:6379"}
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: env) end
    assert error.message =~ ~s(source_store: "url" is only valid with type: redis)

    path = tmp_config("source_store: {type: redis}")
    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(source_store: missing required key "url")
  end

  test "source_from_map!/2 is the YAML validation, wrapped" do
    opts =
      Config.source_from_map!("acme.new", %{"sinks" => [%{"type" => "log"}]})

    assert opts == [sinks: [{Ankusa.Sink.Log, []}]]

    error =
      assert_raise ConfigError, fn ->
        Config.source_from_map!("acme.new", %{})
      end

    assert error.message ==
             ~s(sources.acme.new.sinks: missing required key "sinks")

    error =
      assert_raise ConfigError, fn ->
        Config.source_from_map!("acme.new", %{"sinks" => [%{"type" => "bogus"}]})
      end

    assert error.message =~ "sources.acme.new.sinks[0].type"
  end

  test "an unknown source_store type is rejected by name" do
    path =
      tmp_config(
        "source_store: {type: postgres}\nsources: {demo: {verify: {type: none}, sinks: [{type: log}]}}"
      )

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ "source_store.type"
    assert error.message =~ ~s(unknown value "postgres")
  end

  test "an unknown source_store key is rejected" do
    path = tmp_config("source_store: {type: static, path: /tmp/x}\n")

    error = assert_raise ConfigError, fn -> Config.load!(path: path, env: %{}) end
    assert error.message =~ ~s(source_store: unknown key "path")
  end

  # ── the whole point of redaction ────────────────────────────────────────────

  test "no fixture secret survives printing the loaded config" do
    for path <- shipped_configs() do
      printed = print_config(path, @fixture_env)

      for secret <- @fixture_secrets do
        refute printed =~ secret, "#{path} leaked #{inspect(secret)}"
      end

      # Every shipped example config redacts at least one secret, so the refute
      # above is not vacuous. The baked demo config (`rel/ankusa.yml`) is
      # deliberately secret-free.
      if path != "rel/ankusa.yml" do
        assert printed =~ "[REDACTED]", "#{path} should redact at least one secret"
      end
    end
  end

  test "a static GCS token does not survive printing" do
    printed = print_config(tmp_config(storage_gcs(%{auth: "token", token: "ya29.leak"})))

    refute printed =~ "ya29.leak"
  end

  test "http sink header values do not survive printing" do
    path =
      tmp_config("""
      sources:
        a:
          verify: {type: none}
          sinks:
            - {type: http, url: "https://sink.invalid", allow_unsigned: true, headers: {authorization: "Bearer leak"}}
      """)

    refute print_config(path) =~ "Bearer leak"
  end

  # ── egress ──────────────────────────────────────────────────────────────────

  describe "egress" do
    test "defaults: https only, every private range denied" do
      config = Config.load!(path: tmp_config("sources: {}\n"), env: %{}).config

      assert config.egress == Ankusa.HttpClient.Egress.default_policy()
      assert config.egress.allow_insecure_http == false
      assert "169.254.0.0/16" in config.egress.deny_cidrs
      assert config.egress.deny_hosts == ["metadata.google.internal"]
    end

    test "the section is read key by key over the defaults" do
      path =
        tmp_config("""
        egress:
          allow_insecure_http: true
          allow_cidrs: ["10.20.0.0/16", "fd00:1::/32"]
          allow_hosts: worker, jobs.internal
          deny_hosts: []
        """)

      egress = Config.load!(path: path, env: %{}).config.egress

      assert egress.allow_insecure_http
      assert egress.allow_cidrs == ["10.20.0.0/16", "fd00:1::/32"]
      assert egress.allow_hosts == ["worker", "jobs.internal"]
      assert egress.deny_hosts == []
      assert egress.deny_cidrs == Ankusa.HttpClient.Egress.default_policy().deny_cidrs
    end

    test "a bad value names its key" do
      assert_raise ConfigError, ~r/egress.allow_cidrs: invalid CIDR "10.0.0.0\/99"/, fn ->
        Config.load!(path: tmp_config("egress: {allow_cidrs: [\"10.0.0.0/99\"]}\n"), env: %{})
      end

      assert_raise ConfigError, ~r/egress.allow_insecure_http/, fn ->
        Config.load!(path: tmp_config("egress: {allow_insecure_http: \"yes\"}\n"), env: %{})
      end

      assert_raise ConfigError, ~r/egress.*allow_everything/, fn ->
        Config.load!(path: tmp_config("egress: {allow_everything: true}\n"), env: %{})
      end
    end

    test "an http sink must be https, unless egress.allow_insecure_http" do
      yaml = """
      sources:
        a:
          verify: {type: none}
          sinks: [{type: http, url: "http://hooks.example/h?token=sekrit", allow_unsigned: true}]
      """

      error =
        assert_raise ConfigError, ~r/sources.a.sinks\[0\].url: must be an https:\/\/ URL/, fn ->
          Config.load!(path: tmp_config(yaml), env: %{})
        end

      refute error.message =~ "sekrit", "the URL may hold credentials"

      allowed = tmp_config("egress: {allow_insecure_http: true}\n" <> yaml)
      assert %Ankusa.Config{} = Config.load!(path: allowed, env: %{}).config
    end

    test "a lifecycle http sink is held to the same rule" do
      yaml = """
      lifecycle:
        sinks: [{type: http, url: "http://events.example/", allow_unsigned: true}]
      """

      assert_raise ConfigError, ~r/lifecycle.sinks\[0\].url: must be an https:\/\/ URL/, fn ->
        Config.load!(path: tmp_config(yaml), env: %{})
      end

      assert %Ankusa.Config{} =
               Config.load!(
                 path: tmp_config("egress: {allow_insecure_http: true}\n" <> yaml),
                 env: %{}
               ).config
    end

    test "a sink URL that is not an absolute http(s) URL is refused" do
      for url <- ["ftp://hooks.example/", "hooks.example/path", "/just/a/path"] do
        yaml =
          "sources: {a: {verify: {type: none}, sinks: [{type: http, allow_unsigned: true, url: \"#{url}\"}]}}\n"

        assert_raise ConfigError,
                     ~r/sources.a.sinks\[0\].url: must be an? (absolute )?http\(s\) URL/,
                     fn ->
                       Config.load!(path: tmp_config(yaml), env: %{})
                     end
      end
    end

    test "API-submitted sources are held to the configured policy when written" do
      spec = %{
        "verify" => %{"type" => "none"},
        "sinks" => [
          %{"type" => "http", "url" => "http://hooks.example/h", "allow_unsigned" => true}
        ]
      }

      assert_raise ConfigError,
                   ~r/sources.acme.new.sinks\[0\].url: must be an https:\/\/ URL/,
                   fn ->
                     Config.source_from_map!("acme.new", spec)
                   end

      strict = "source_store: {type: persistent}\n"
      loose = strict <> "egress: {allow_insecure_http: true}\n"

      {Ankusa.SourceStore.Persistent, opts} =
        Config.load!(path: tmp_config(strict), env: %{}).config.source_store

      assert_raise ConfigError, ~r/must be an https:\/\/ URL/, fn ->
        opts[:decoder].("acme.new", spec)
      end

      {Ankusa.SourceStore.Persistent, opts} =
        Config.load!(path: tmp_config(loose), env: %{}).config.source_store

      assert [sinks: [{Ankusa.Sink.Http, [url: "http://hooks.example/h", allow_unsigned: true]}]] =
               Keyword.take(opts[:decoder].("acme.new", spec), [:sinks])
    end

    test "an HTTP sink is signed by default: no secret and no allow_unsigned fails the load" do
      yaml = fn sink ->
        "sources: {a: {verify: {type: none}, sinks: [{type: http, url: \"https://h.example/\"#{sink}}]}}\n"
      end

      assert_raise ConfigError,
                   ~r/sources.a.sinks\[0\]: Sink.Http requires secret.*allow_unsigned: true/,
                   fn -> Config.load!(path: tmp_config(yaml.("")), env: %{}) end

      assert_raise ConfigError, ~r/sources.a.sinks\[0\]: Sink.Http requires secret/, fn ->
        Config.load!(path: tmp_config(yaml.(", allow_unsigned: false")), env: %{})
      end

      assert_raise ConfigError, ~r/sources.a.sinks\[0\].allow_unsigned/, fn ->
        Config.load!(path: tmp_config(yaml.(", allow_unsigned: \"maybe\"")), env: %{})
      end

      for ok <- [", secret: whsec_YWJj", ", allow_unsigned: true"] do
        assert %Ankusa.Config{} = Config.load!(path: tmp_config(yaml.(ok)), env: %{}).config
      end

      lifecycle = "lifecycle: {sinks: [{type: http, url: \"https://events.example/\"}]}\n"

      assert_raise ConfigError, ~r/lifecycle.sinks\[0\]: Sink.Http requires secret/, fn ->
        Config.load!(path: tmp_config(lifecycle), env: %{})
      end
    end

    test "an API-submitted source with an unsigned HTTP sink is refused when written" do
      spec = %{
        "verify" => %{"type" => "none"},
        "sinks" => [%{"type" => "http", "url" => "https://hooks.example/h"}]
      }

      assert_raise ConfigError, ~r/sources.acme.new.sinks\[0\]: Sink.Http requires secret/, fn ->
        Config.source_from_map!("acme.new", spec)
      end

      signed = put_in(spec, ["sinks", Access.at(0), "secret"], "whsec_YWJj")

      assert [sinks: [{Ankusa.Sink.Http, [url: _, secret: "whsec_YWJj"]}]] =
               Keyword.take(Config.source_from_map!("acme.new", signed), [:sinks])
    end

    test "per-sink TLS keys reach the sink; verification is on unless the sink says otherwise" do
      ca = tmp_config("not a real bundle, but a file\n")

      path =
        tmp_config("""
        sources:
          a:
            verify: {type: none}
            sinks:
              - {type: http, url: "https://private-ca.example/h", cacertfile: "#{ca}", allow_unsigned: true}
              - {type: http, url: "https://self-signed.example/h", allow_insecure_tls: true, allow_unsigned: true}
              - {type: http, url: "https://default.example/h", allow_unsigned: true}
        """)

      source = source_from(Config.load!(path: path, env: %{}).config, "a")

      assert [
               {Ankusa.Sink.Http, private},
               {Ankusa.Sink.Http, insecure},
               {Ankusa.Sink.Http, default}
             ] = source.sinks

      assert private[:cacertfile] == ca
      assert insecure[:allow_insecure_tls] == true
      refute Keyword.has_key?(default, :allow_insecure_tls)
      refute Keyword.has_key?(default, :cacertfile)
    end

    test "a cacertfile that is not a file, or a non-boolean allow_insecure_tls, fails the load" do
      sink = fn extra ->
        tmp_config("""
        sources:
          a:
            verify: {type: none}
            sinks: [{type: http, url: "https://h.example/", allow_unsigned: true, #{extra}}]
        """)
      end

      assert_raise ConfigError,
                   ~r/sources.a.sinks\[0\]: Sink.Http cacertfile "\/nope\/ca.pem" is not a readable file/,
                   fn ->
                     Config.load!(path: sink.("cacertfile: /nope/ca.pem"), env: %{})
                   end

      assert_raise ConfigError, ~r/sources.a.sinks\[0\].allow_insecure_tls/, fn ->
        Config.load!(path: sink.("allow_insecure_tls: \"yes\""), env: %{})
      end
    end

    test "the printed config shows the policy, and a sink's TLS opt-out but not its CA path" do
      ca = tmp_config("a file\n")

      path =
        tmp_config("""
        egress: {allow_cidrs: ["10.20.0.0/16"]}
        sources:
          a:
            verify: {type: none}
            sinks: [{type: http, url: "https://h.example/", cacertfile: "#{ca}", allow_insecure_tls: true, allow_unsigned: true}]
        """)

      printed = print_config(path)

      assert printed =~ "10.20.0.0/16"
      assert printed =~ "metadata.google.internal"
      assert printed =~ ~s("allow_insecure_tls":true)
      refute printed =~ ca
    end
  end

  # ── helpers ─────────────────────────────────────────────────────────────────

  defp shipped_configs, do: ["rel/ankusa.yml" | Path.wildcard("config-examples/*.yml")]

  # The store is a plain map of source_id => opts; `Source.new/2` is what the
  # running store would do with them.
  defp source_from(config, id) do
    {Ankusa.SourceStore.Static, store} = config.source_store
    Ankusa.Source.new(id, store[:sources][id])
  end

  defp print_config(path, env \\ %{}) do
    Config.load!(path: path, env: env).config
    |> Ankusa.Admin.Redact.config()
    |> JSON.encode!()
  end

  defp tmp_config(yaml) do
    path = Path.join(System.tmp_dir!(), "ankusa_config_#{System.unique_integer([:positive])}.yml")
    File.write!(path, yaml)
    on_exit(fn -> File.rm(path) end)
    path
  end

  defp gcs_opts(gcs) do
    config = Config.load!(path: tmp_config(storage_gcs(gcs)), env: %{}).config
    config.storage.blob_store
  end

  defp storage_gcs(gcs) do
    """
    storage:
      type: gcs
      gcs:
    #{indent(Map.put(gcs, :bucket, "fixture-bucket"))}
    sources: {demo: {verify: {type: none}, sinks: [{type: log}]}}
    """
  end

  defp nats_opts(auth) do
    config = Config.load!(path: tmp_config(nats_sink(auth)), env: %{}).config
    {Ankusa.SourceStore.Static, store} = config.source_store
    source = Ankusa.Source.new("a", store[:sources]["a"])
    [sink] = source.sinks
    sink
  end

  defp nats_error(auth) do
    assert_raise ConfigError, fn -> Config.load!(path: tmp_config(nats_sink(auth)), env: %{}) end
  end

  # One source whose only sink is NATS, with the auth block spliced in beside
  # the sink's own keys (an empty string for "no auth block at all"). The
  # interpolation sits at the same static indentation as `servers:` so the
  # heredoc's dedent leaves it under `sinks`, not at the root.
  defp nats_sink(auth) do
    """
    sources:
      a:
        verify: {type: none}
        sinks:
          - type: nats
            servers: ["n1:4222"]
            subject: ankusa.a
            #{auth}
    """
  end

  # Renders a map as YAML at one more level of indentation than the key above.
  defp indent(map) do
    map
    |> Enum.map_join("\n", fn {key, value} -> "    #{key}: #{render(value)}" end)
  end

  defp render(value) when is_binary(value), do: inspect(value)
  defp render(value), do: to_string(value)
end
