defmodule AnkusaExample.Ingest.Application do
  @moduledoc """
  A `Ankusa.Instance` configured entirely from environment variables — the
  same wrapper as `examples/rabbitmq-consumer/ingest_app`, with
  `Ankusa.Sink.Kafka` in place of `Ankusa.Sink.RabbitMQ`.

      curl -> Ankusa (edge/dispatch/storage) -> Ankusa.Sink.Kafka -> topic
                                            \\-> Ankusa.Storage.Compactor -> S3 (segments)

  The same image runs the claim-check gateway (`ANKUSA_ROLES=claim_check`, see
  `docker-compose.yml`: a role-less core instance and `Ankusa.Gateway` beside
  it): both point `storage.blob_store` at the same bucket, so a claim ref
  checked in by ingest redeems through the gateway's HTTP API, which is all
  the worker can reach.
  """

  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    {roles, gateway?} = roles()
    config = build_config(roles)
    gateway = if gateway?, do: [{Ankusa.Gateway, gateway_config(config)}], else: []

    Logger.info(
      "[ankusa-example] starting: roles=#{inspect(config.roles)} port=#{config.port} " <>
        "gateway=#{if gateway?, do: env_int("CLAIM_CHECK_PORT", 4001), else: "off"} topic=#{topic()} " <>
        "brokers=#{Enum.join(brokers(), ",")}"
    )

    Supervisor.start_link([{Ankusa.Instance, config}] ++ gateway,
      strategy: :one_for_one,
      name: __MODULE__
    )
  end

  defp build_config(roles) do
    Ankusa.Config.new(
      instance: :default,
      port: env_int("PORT", 4000),
      data_dir: env("DATA_DIR", "./data"),
      roles: roles,
      storage: %{blob_store: {Ankusa.Gateway.BlobStore.S3, s3_opts()}},
      source_store: {Ankusa.SourceStore.Static, sources: %{"demo" => source()}}
    )
  end

  # The gateway runs beside the instance, after it, on the same instance name.
  defp gateway_config(config) do
    Ankusa.Gateway.Config.new(
      instance: config.instance,
      port: env_int("CLAIM_CHECK_PORT", 4001),
      # reached as http://claim-check:4001 from the other containers
      ip: "0.0.0.0",
      # Demo: the compose network is the boundary. Real deployments list
      # authenticators (token, jwt, mtls) under auth.authenticators.
      auth: %{allow_insecure: true},
      # The gateway reads claims through the instance's engine (the instance
      # starts first), so from the bucket the dispatch nodes write them to.
      claim_check: :external
    )
  end

  # `ANKUSA_ROLES` as the images read it: `claim_check` is the gateway, which
  # runs beside the instance; core gets the rest (none at all is a
  # gateway-only node).
  defp roles do
    names =
      "ANKUSA_ROLES"
      |> System.get_env("edge,dispatch,storage")
      |> String.split(",", trim: true)
      |> Enum.map(&String.trim/1)

    {core, gateway} = Enum.split_with(names, &(&1 != "claim_check"))
    roles = if core == [], do: [], else: Ankusa.Config.parse_roles!(Enum.join(core, ","))
    {roles, gateway != []}
  end

  defp source do
    [
      verifier: {Ankusa.Verifier.None, []},
      on_verify_failure: :accept_flag,
      sinks: [
        {Ankusa.Sink.Kafka,
         brokers: brokers(), topic: topic(), inline_max_bytes: env_int("INLINE_MAX_BYTES", 8_192)}
      ]
    ]
  end

  defp s3_opts do
    [
      bucket: env("S3_BUCKET", "ankusa-example"),
      region: env("S3_REGION", "us-east-1"),
      endpoint: env("S3_ENDPOINT", "http://localhost:4566"),
      access_key_id: env("S3_ACCESS_KEY_ID", "test"),
      secret_access_key: env("S3_SECRET_ACCESS_KEY", "test")
    ]
  end

  defp brokers, do: "KAFKA_BROKERS" |> env("localhost:19092") |> String.split(",", trim: true)
  defp topic, do: env("KAFKA_TOPIC", "ankusa.events")

  defp env(key, default), do: System.get_env(key, default)
  defp env_int(key, default), do: key |> System.get_env() |> parse_int(default)

  defp parse_int(nil, default), do: default

  defp parse_int(v, default) do
    case Integer.parse(v) do
      {n, _} -> n
      :error -> default
    end
  end
end
