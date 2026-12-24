defmodule AnkusaKafka.MixProject do
  use Mix.Project

  @version "0.8.0"
  @source_url "https://github.com/jamescarr/ankusa"

  # Same forced-split pattern as ankusa_rabbitmq: `ankusa` core stays free of
  # `:brod` and the `crc32cer` NIF it pulls in (which needs CMake to build) —
  # this package exists only for deployments that opt into a Kafka sink.
  def project do
    [
      app: :ankusa_kafka,
      version: @version,
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description: "Ankusa.Sink adapter producing delivered hooks to a Kafka topic.",
      package: package(),
      source_url: @source_url,
      homepage_url: @source_url,
      docs: docs(),
      test_coverage: [summary: [threshold: 80]],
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
        "Changelog" => "https://hexdocs.pm/ankusa_kafka/changelog.html"
      },
      files: ~w(lib .formatter.exs mix.exs README.md LICENSE CHANGELOG.md)
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "CHANGELOG.md"],
      source_ref: "ankusa_kafka-v#{@version}",
      source_url_pattern:
        "#{@source_url}/blob/ankusa_kafka-v#{@version}/packages/ankusa_kafka/%{path}#L%{line}",
      deps: [ankusa: "https://hexdocs.pm/ankusa"]
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      # The intake adapters this application ships (`Ankusa.Intake.adapters/0`).
      env: [ankusa_intake_adapters: [kafka: Ankusa.Intake.Kafka]],
      mod: {Ankusa.Sink.Kafka.Application, []}
    ]
  end

  defp deps do
    ankusa_deps() ++
      [
        {:brod, "~> 4.6"},
        {:ex_doc, "~> 0.40", only: :dev, runtime: false},
        {:credo, "~> 1.7", only: :dev, runtime: false},
        {:dialyxir, "~> 1.4", only: :dev, runtime: false}
      ]
  end

  # Path dep for local monorepo development/test; the Hex-published version
  # is what a consumer installing from Hex.pm actually resolves — Hex
  # rejects packages with path/git deps, so this "poncho project" split is
  # required for this package to be publishable at all. Mix rejects two
  # entries for the same app regardless of :only, so this has to be a
  # single conditional entry, not a duplicate-with-disjoint-:only pair.
  defp ankusa_deps do
    if Mix.env() in [:dev, :test] do
      [
        {:ankusa, path: "../ankusa"},
        # Core's own requirement on this is the Hex release, which Mix resolves
        # when it loads `../ankusa` as a dependency (deps load under :prod), so
        # the checkout is pinned here the same way `:ankusa` is.
        {:async_api_spex, path: "../async_api_spex", override: true},
        # Core's optional dependency (ADR 0006), for the claim round trip in
        # this package's tests. `override: true` for the same reason as above:
        # core, loaded under :prod, asks for the Hex release.
        {:ankusa_gateway, path: "../ankusa_gateway", override: true}
      ]
    else
      # `~> 0.8`, not older: the sink is built on `Ankusa.Sink.Messaging` and
      # its brod clients on `Ankusa.Sink.Connections`, and `Ankusa.Intake.Kafka`
      # implements `Ankusa.Intake`; core ships all three from 0.7.0, so Hex must
      # never pair this with an older core. Publish core first.
      # 0.8 because the Elixir family shares its major.minor (docs/releasing.md).
      [{:ankusa, "~> 0.8"}]
    end
  end
end
