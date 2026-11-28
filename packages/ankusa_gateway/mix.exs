defmodule AnkusaGateway.MixProject do
  use Mix.Project

  @version "0.0.0"
  @source_url "https://github.com/jamescarr/ankusa"

  # Its own package (ADRs 0005 and 0006): an object storage gateway that stands
  # alone. It owns the claim engine (packs, placement, the read cache and
  # reader), the object store adapters, its listener and its authentication;
  # it depends on no part of Ankusa core, which takes it as an optional
  # dependency for claim checks.
  def project do
    [
      app: :ankusa_gateway,
      version: @version,
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      elixirc_paths: elixirc_paths(Mix.env()),
      deps: deps(),
      description:
        "An object storage gateway: packs many small writes into one object, serves ranged " <>
          "reads through a cache with coalescing and adaptive limits, and fronts S3, GCS, " <>
          "Azure Blob, OCI and the local filesystem with pluggable authentication and " <>
          "authorization.",
      package: package(),
      source_url: @source_url,
      homepage_url: @source_url,
      docs: docs(),
      # The shared test support is not product code.
      test_coverage: [
        summary: [threshold: 80],
        ignore_modules: [~r/^Ankusa\.Gateway\.Test\./, Ankusa.Gateway.TestHelpers]
      ],
      # Every PLT lives under _build, which CI caches (keyed on the toolchain pins
      # and mix.lock), so a run rebuilds a PLT only when one of them changed.
      dialyzer: [plt_core_path: "_build/plts", plt_local_path: "_build/plts"]
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      links: %{
        "GitHub" => @source_url,
        "Changelog" => "https://hexdocs.pm/ankusa_gateway/changelog.html"
      },
      files: ~w(lib priv .formatter.exs mix.exs README.md LICENSE CHANGELOG.md)
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "CHANGELOG.md"],
      source_ref: "ankusa_gateway-v#{@version}",
      source_url_pattern:
        "#{@source_url}/blob/ankusa_gateway-v#{@version}/packages/ankusa_gateway/%{path}#L%{line}"
    ]
  end

  # The application owns the node-wide pieces every gateway shares: the
  # credential caches, the outbound HTTP pools and `Ankusa.Gateway.Registry`.
  # An embedder starts `{Ankusa.Gateway, config}` under its own supervisor.
  def application do
    [extra_applications: [:logger, :crypto, :xmerl], mod: {Ankusa.Gateway.Application, []}]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:plug, "~> 1.18 and >= 1.20.4"},
      {:bandit, "~> 1.14 and >= 1.14.1"},
      {:jose, "~> 1.11 and >= 1.11.13"},
      {:nebulex, "~> 3.0"},
      {:nebulex_local, "~> 3.0"},
      # The HTTP client of the object stores and of every backend the gateway
      # calls (`Ankusa.Gateway.HttpClient`), over its own Finch pools.
      {:req, "~> 0.7"},
      {:finch, "~> 0.25"},
      # The CA bundle Mint falls back to when OTP cannot load the OS trust store.
      {:castore, "~> 1.0"},
      # AWS Signature V4 for `Ankusa.Gateway.BlobStore.S3`.
      {:aws_signature, "~> 0.4"},
      {:telemetry_metrics, "~> 1.2"},
      # The Prometheus reporter of a standalone gateway's `/metrics`.
      {:telemetry_metrics_prometheus_core, "~> 1.2"},
      {:yaml_elixir, "~> 2.12", only: :test},
      {:stream_data, "~> 1.1", only: :test},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:credo, "~> 1.7", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: :dev, runtime: false},
      {:sobelow, "~> 0.14", only: :dev, runtime: false}
    ]
  end
end
