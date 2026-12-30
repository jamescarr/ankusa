defmodule AnkusaConsole.MixProject do
  use Mix.Project

  # Read by the release tooling: `sed -n 's/^  @version "\(.*\)"$/\1/p'`.
  # Its own artifact (the `jamescarr/ankusa-console` Docker image), tagged
  # `ankusa_console-vX.Y.Z`, never published to Hex.
  @version "0.1.0"

  def project do
    [
      app: :ankusa_console,
      version: @version,
      elixir: "~> 1.20",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      aliases: aliases(),
      deps: deps(),
      compilers: [:phoenix_live_view] ++ Mix.compilers(),
      listeners: [Phoenix.CodeReloader],
      releases: [ankusa_console: [include_executables_for: [:unix]]],
      test_coverage: [
        summary: [threshold: 80],
        ignore_modules: [
          AnkusaConsoleWeb.Telemetry,
          AnkusaConsoleWeb.CoreComponents,
          AnkusaConsoleWeb.GalleryLive
        ]
      ],
      # Every PLT lives under _build, which CI caches (keyed on the toolchain pins
      # and mix.lock), so a run rebuilds a PLT only when one of them changed.
      dialyzer: [plt_core_path: "_build/plts", plt_local_path: "_build/plts"]
    ]
  end

  def application do
    [
      mod: {AnkusaConsole.Application, []},
      extra_applications: [:logger, :runtime_tools]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  # The console is an HTTP client of the nodes (`req`), and a subscriber of
  # the lifecycle events they publish on NATS, Kafka or Redis (`gnat`, `brod`,
  # `redix`). `ankusa_sdk` is there for its message and lifecycle-event
  # decoders; no other Ankusa package is.
  defp deps do
    [
      {:phoenix, "~> 1.8.15"},
      {:phoenix_html, "~> 4.1"},
      {:phoenix_live_view, "~> 1.2.18"},
      {:phoenix_live_reload, "~> 1.2", only: :dev},
      {:lazy_html, ">= 0.1.0", only: :test},
      {:esbuild, "~> 0.10", runtime: Mix.env() == :dev},
      {:tailwind, "~> 0.5", runtime: Mix.env() == :dev},
      {:heroicons,
       github: "tailwindlabs/heroicons",
       tag: "v2.2.0",
       sparse: "optimized",
       app: false,
       compile: false,
       depth: 1},
      {:daisyui,
       github: "saadeghi/daisyui",
       tag: "v5.8.1",
       sparse: "packages/bundle",
       app: false,
       compile: false,
       depth: 1},
      {:telemetry_metrics, "~> 1.0"},
      {:telemetry_poller, "~> 1.0"},
      {:bandit, "~> 1.14 and >= 1.14.1"},
      {:req, "~> 0.7"},
      {:ankusa_sdk, path: "../sdk-elixir"},
      {:gnat, "~> 1.18"},
      {:brod, "~> 4.6"},
      {:redix, "~> 1.5"},
      # Reads the operator API's OpenAPI document in the contract test.
      {:yaml_elixir, "~> 2.12", only: [:dev, :test]},
      # Static analysis gates run by `mise run check:package` (dev only).
      {:credo, "~> 1.7", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: :dev, runtime: false},
      {:sobelow, "~> 0.14", only: :dev, runtime: false}
    ]
  end

  defp aliases do
    [
      setup: ["deps.get", "assets.setup", "assets.build"],
      "assets.setup": ["tailwind.install --if-missing", "esbuild.install --if-missing"],
      "assets.build": ["compile", "tailwind ankusa_console", "esbuild ankusa_console"],
      "assets.deploy": [
        "tailwind ankusa_console --minify",
        "esbuild ankusa_console --minify",
        "phx.digest"
      ]
    ]
  end
end
