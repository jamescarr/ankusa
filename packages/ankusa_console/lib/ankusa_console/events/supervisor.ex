defmodule AnkusaConsole.Events.Supervisor do
  @moduledoc """
  The lifecycle event sources `ANKUSA_CONSOLE_EVENTS` lists: one child per
  source (`AnkusaConsole.Events.Source`), from its module, and the intake's
  tables (`AnkusaConsole.Events.create_tables/1`), created here so a source
  that restarts finds them.

  A source's module: `nats` is `AnkusaConsole.Events.NATS`, `kafka`
  `AnkusaConsole.Events.Kafka`, `redis` `AnkusaConsole.Events.Redis`. A source
  whose module is not in this build is a boot error
  (`sources/2`): `config error: ANKUSA_CONSOLE_EVENTS: <name> is not built
  into this console`.
  """

  use Supervisor

  alias AnkusaConsole.{Config, Events}

  @modules %{
    nats: AnkusaConsole.Events.NATS,
    kafka: AnkusaConsole.Events.Kafka,
    redis: AnkusaConsole.Events.Redis
  }

  @doc """
  The sources a configuration lists, as `{name, module}`, or the message that
  says one is not built into this console.
  """
  @spec sources(Config.t(), %{atom() => module()}) ::
          {:ok, [{atom(), module()}]} | {:error, String.t()}
  def sources(%Config{events: names}, modules \\ @modules) do
    Enum.reduce_while(names, {:ok, []}, fn name, {:ok, acc} ->
      module = Map.get(modules, name)

      if module && Code.ensure_loaded?(module),
        do: {:cont, {:ok, acc ++ [{name, module}]}},
        else: {:halt, {:error, "ANKUSA_CONSOLE_EVENTS: #{name} is not built into this console"}}
    end)
  end

  @doc """
  Start the sources. Options: `:sources` (`[{name, module}]`, from
  `sources/2`; required), `:config` (each source's config by name; the booted
  configuration's), `:tables` (`AnkusaConsole.Events.tables/0`), `:name`
  (`#{inspect(__MODULE__)}`).
  """
  @spec start_link(keyword()) :: Supervisor.on_start()
  def start_link(opts) do
    Supervisor.start_link(__MODULE__, opts, name: Keyword.get(opts, :name, __MODULE__))
  end

  @impl true
  def init(opts) do
    Events.create_tables(Keyword.get(opts, :tables, Events.tables()))

    config =
      Keyword.get_lazy(opts, :config, fn -> Map.take(Config.get(), Map.keys(@modules)) end)

    children =
      for {name, module} <- Keyword.fetch!(opts, :sources) do
        Supervisor.child_spec(module.child_spec(Map.fetch!(config, name)), id: name)
      end

    Supervisor.init(children, strategy: :one_for_one, max_restarts: 100, max_seconds: 10)
  end
end
