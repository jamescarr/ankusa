defmodule AnkusaGatewayServer.Config do
  @moduledoc """
  The gateway image's config file (`jamescarr/ankusa-gateway`), turned into an
  `%Ankusa.Gateway.Config{}`.

  The format is `jamescarr/ankusa`'s (`config_version: 3`), restricted to the
  sections a gateway reads: `config_version node log listener metrics tracing
  secrets egress storage claim_check gateway`. A section only the full image
  reads (`sources`, `dispatch`, `admin`, …) is refused by name; anything else
  is an unknown key. The pipeline is the full image's
  (`AnkusaGatewayServer.Document`): locate (`ANKUSA_CONFIG`, else
  `/etc/ankusa/gateway.yml`, else `./gateway.yml`, else defaults with a
  warning), migrate a version-1 file, substitute `${…}`, apply the environment
  overrides below, resolve `${file:}` / `${sm:}` (`AnkusaGatewayServer.Secrets`),
  validate.

  `node.roles`, when present, must be `[claim_check]`: this image runs only the
  gateway.

  One file serves the image and a node of the full image alike, so the keys
  only a node reads (`node.region`, `listener.tls`, `listener.drain_timeout_ms`,
  `metrics.detail`, `metrics.max_series_per_metric`, `secrets.*`, the
  `storage` keys beside its store, `claim_check.redeem_grace_ms`,
  `sweep_max_objects` and `bucket_expiry_days`, the `egress` policy keys) are
  accepted and type-checked, then not used. The gateway takes its claim
  engine from `claim_check` (its stores defaulting to `storage`'s), its
  listener limits from `listener`, its metrics listener from `metrics` and its
  connection pools from `egress.pools`. A `type: local` store with no `root`
  lives under `node.data_dir` (default `./data`), at `default/segments`.

  ## Env overrides

  | Variable | Field |
  | --- | --- |
  | `ANKUSA_ROLES` | `node.roles` |
  | `ANKUSA_DATA_DIR` | `node.data_dir` |
  | `ANKUSA_REGION` | `node.region` |
  | `ANKUSA_LOG_LEVEL`, `ANKUSA_LOG_FORMAT` | `log.level`, `log.format` |
  | `ANKUSA_CLAIM_CHECK_PORT`, `ANKUSA_CLAIM_CHECK_IP` | `gateway.port`, `gateway.ip` |
  | `ANKUSA_CLAIM_CHECK_TOKEN` | `gateway.auth.authenticators`: one token holding `claims:read`, `tenant:*` |
  | `ANKUSA_STORAGE_TYPE` | `storage.type` |
  | `ANKUSA_S3_BUCKET`, `ANKUSA_S3_REGION` | `storage.s3.bucket`, `storage.s3.region` |
  | `ANKUSA_GCS_BUCKET` | `storage.gcs.bucket` |
  | `ANKUSA_METRICS_ENABLED`, `ANKUSA_METRICS_PORT`, `ANKUSA_METRICS_IP` | `metrics.enabled`, `metrics.port`, `metrics.ip` |

  Every failure raises `AnkusaGatewayServer.ConfigError`; `load_or_halt!/0`
  prints it and exits 78.
  """

  require Logger

  import AnkusaGatewayServer.Schema
  import AnkusaGatewayServer.Sections

  alias AnkusaGatewayServer.{ConfigError, Document, GatewaySection, Secrets}

  @default_path "/etc/ankusa/gateway.yml"
  @fallback_path "./gateway.yml"
  @config_version 3
  # Version 3 renamed sink and intake options, which a gateway file has none of.
  @migrations %{
    1 => &AnkusaGatewayServer.Document.migrate_gateway_keys/1,
    2 => &Function.identity/1
  }

  @root_keys ~w(config_version node log listener metrics tracing secrets egress storage claim_check gateway)
  # What the full image reads and this one does not.
  @full_image_keys ~w(http admin routes rate_limits dedupe fleet quarantine batcher dispatch wal
                      intake backup sources source_store lifecycle audit tenants queue archive health)
  @node_keys ~w(roles data_dir region)

  @env_overrides [
    {"ANKUSA_ROLES", ["node", "roles"]},
    {"ANKUSA_DATA_DIR", ["node", "data_dir"]},
    {"ANKUSA_REGION", ["node", "region"]},
    {"ANKUSA_LOG_LEVEL", ["log", "level"]},
    {"ANKUSA_LOG_FORMAT", ["log", "format"]},
    {"ANKUSA_CLAIM_CHECK_PORT", ["gateway", "port"]},
    {"ANKUSA_CLAIM_CHECK_IP", ["gateway", "ip"]},
    {"ANKUSA_STORAGE_TYPE", ["storage", "type"]},
    {"ANKUSA_S3_BUCKET", ["storage", "s3", "bucket"]},
    {"ANKUSA_S3_REGION", ["storage", "s3", "region"]},
    {"ANKUSA_GCS_BUCKET", ["storage", "gcs", "bucket"]},
    {"ANKUSA_METRICS_ENABLED", ["metrics", "enabled"]},
    {"ANKUSA_METRICS_PORT", ["metrics", "port"]},
    {"ANKUSA_METRICS_IP", ["metrics", "ip"]}
  ]

  @typedoc """
  The gateway's config, the document it was built from with every substitution
  made, the log and tracing settings, and what the `${file:}` / `${sm:}`
  references resolved to.
  """
  @type loaded :: %{
          gateway: Ankusa.Gateway.Config.t(),
          doc: map(),
          log: %{format: :text | :json, level: Logger.level()},
          tracing: AnkusaGatewayServer.Sections.tracing(),
          secrets: Secrets.t()
        }

  @doc """
  Read, migrate, interpolate, validate and translate the config file.

  Options: `:env` (default `System.get_env/0`), `:path` (overrides
  `ANKUSA_CONFIG`), `:secrets` and `refresh: true` as for
  `AnkusaGatewayServer.Secrets.resolve/3`.
  """
  @spec load!(keyword()) :: loaded()
  def load!(opts \\ []) do
    env = Keyword.get(opts, :env, System.get_env())

    raw =
      opts
      |> Keyword.get(:path)
      |> Document.read!(env,
        default_path: @default_path,
        fallback_path: @fallback_path,
        on_missing: fn ->
          Logger.warning("[ankusa] no config file found; starting the gateway on defaults")
          %{}
        end
      )
      |> Document.migrate!(@config_version, @migrations)

    # Before interpolation and secrets: a full image's file mounted here names
    # its `sources:` (whose `${VAR}`s are not set for the gateway), not a
    # missing variable.
    root_keys!(raw)

    {doc, secrets} =
      raw
      |> Document.interpolate(env, [])
      |> Document.apply_overrides(env, @env_overrides)
      |> Document.claim_check_token(env)
      |> Secrets.resolve(Keyword.get(opts, :secrets), Keyword.take(opts, [:refresh]))

    # The sections whose keys a node reads and the gateway does not: checked
    # for type all the same, so one file fails `check-config` here as it would
    # on a node.
    data_dir = node_section(doc)
    _ = secrets_section(doc)
    _ = egress_section(doc)

    adapters = gateway_adapters(default_root(data_dir || "./data"))

    %{
      gateway:
        GatewaySection.parse!(doc,
          check_exposure: true,
          adapters: adapters,
          runtime: gateway_runtime(doc, adapters)
        ),
      doc: doc,
      log: log!(doc),
      tracing: tracing!(doc),
      secrets: secrets
    }
  end

  @doc """
  `load!/0` for boot and the `check-config` and `print-config` commands: a
  `ConfigError` is printed to stderr as `ankusa-gateway: invalid
  configuration` plus the message, and the VM halts with 78 (`EX_CONFIG`).
  """
  @spec load_or_halt!() :: loaded()
  def load_or_halt! do
    load!()
  rescue
    error in ConfigError ->
      IO.write(:stderr, "ankusa-gateway: invalid configuration\n  " <> error.message <> "\n")
      System.halt(78)
  end

  defp root_keys!(doc) do
    case Enum.find(Map.keys(doc), &(&1 in @full_image_keys)) do
      nil ->
        check_keys!(doc, @root_keys, [])

      key ->
        raise ConfigError,
          message:
            "#{key}: not available in the gateway image (jamescarr/ankusa-gateway); use jamescarr/ankusa"
    end
  end

  # The roles rule; `region` is a node's and only type-checked. Answers
  # `data_dir`, or nil.
  defp node_section(doc) do
    node = section!(doc, "node", @node_keys, [])

    case node["roles"] do
      nil ->
        :ok

      roles ->
        unless string_list!(roles, ["node", "roles"]) == ["claim_check"] do
          raise ConfigError,
            message:
              "node.roles: this image runs only the gateway; remove it or set [claim_check]"
        end
    end

    _ = node["region"] && expect_string(node["region"], ["node", "region"])
    string_opt(node, "data_dir", ["node"])
  end
end
