defmodule AnkusaRedis.MixProject do
  use Mix.Project

  @version "0.8.0"
  @source_url "https://github.com/jamescarr/ankusa"

  # Forced split: `ankusa` core stays free of `:redix`, and every deployment
  # that needs neither the multi-node route store nor the pub/sub sink never
  # compiles it. This package carries both `:redix` users — the route store
  # and `Ankusa.Sink.Redis` — because they share the one dependency. (The
  # decision cache is core's own `nebulex_local`, because every deployment
  # wants that.)
  def project do
    [
      app: :ankusa_redis,
      version: @version,
      elixir: "~> 1.20",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description:
        "Ankusa Redis adapters: route and source stores shared across edge nodes, and a pub/sub sink.",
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
        "Changelog" => "https://hexdocs.pm/ankusa_redis/changelog.html"
      },
      files: ~w(lib .formatter.exs mix.exs README.md LICENSE CHANGELOG.md)
    ]
  end

  defp docs do
    [
      main: "readme",
      extras: ["README.md", "CHANGELOG.md"],
      source_ref: "ankusa_redis-v#{@version}",
      source_url_pattern:
        "#{@source_url}/blob/ankusa_redis-v#{@version}/packages/ankusa_redis/%{path}#L%{line}",
      deps: [ankusa: "https://hexdocs.pm/ankusa"]
    ]
  end

  def application do
    [extra_applications: [:logger], mod: {Ankusa.Sink.Redis.Application, []}]
  end

  defp deps do
    ankusa_deps() ++
      [
        {:redix, "~> 1.5"},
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
  #
  # The requirement is a compatibility fence, not a nicety. Core 0.2.x calls the
  # store as `insert(instance, route)` and `replace(instance, route)`, while this
  # store implements the version-checked `insert/3` and `replace/3` that core has
  # from the 0.3 line on (see `Ankusa.Routes.Store`); and the sink's `describe/2`
  # builds `Ankusa.Sink.Description`, which core has from 0.4.0. Against an older
  # core this would fail, so Hex must never pair them.
  defp ankusa_deps do
    if Mix.env() in [:dev, :test] do
      [
        {:ankusa, path: "../ankusa"},
        # Core's own requirement on this is the Hex release, which Mix resolves
        # when it loads `../ankusa` as a dependency (deps load under :prod), so
        # the checkout is pinned here the same way `:ankusa` is.
        {:async_api_spex, path: "../async_api_spex", override: true}
        # No `:ankusa_gateway` here, on purpose: this package is the standing
        # proof that core runs without its optional dependency (ADR 0006).
      ]
    else
      # `~> 0.8`, not older: the sink is built on `Ankusa.Sink.Messaging` and
      # its connections on `Ankusa.Sink.Connections`, which core ships from
      # 0.7.0, beside what the stores need from 0.6.0 (the ETS
      # `Ankusa.Routes.Snapshot`'s `publish/1,2`, `mutate/3` and
      # `drop_generation/2`, and core's internal `Ankusa.SourceStore.Table`).
      # Publish core first.
      # 0.8 because the Elixir family shares its major.minor (docs/releasing.md).
      [{:ankusa, "~> 0.8"}]
    end
  end
end
