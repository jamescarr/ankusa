defmodule AnkusaConsole.Events.SupervisorTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.{Config, Events}
  alias AnkusaConsole.Events.Source
  alias AnkusaConsole.Events.Supervisor, as: EventsSupervisor

  # A built source that says it connected; its config carries the intake it
  # writes to and the test to tell.
  defmodule Fake do
    use AnkusaConsole.Events.Source, source: :fake

    @impl true
    def child_spec(config),
      do: Source.child_spec(__MODULE__, :nats, config, intake: config.intake)

    @impl true
    def connect(config) do
      send(config.test, {:connected_with, config.name})
      {:ok, config.test, :connected}
    end

    @impl true
    def handle_info(_message, link), do: {:ignore, link}

    @impl true
    def disconnect(_link), do: :ok
  end

  defp config(events), do: struct(Config, events: events)

  describe "sources/2" do
    test "none listed is none" do
      assert EventsSupervisor.sources(config([])) == {:ok, []}
    end

    test "each listed source with its module, in order" do
      modules = %{nats: Fake, redis: Fake}

      assert EventsSupervisor.sources(config([:redis, :nats]), modules) ==
               {:ok, [redis: Fake, nats: Fake]}
    end

    test "a source whose module is not built is the boot error" do
      assert EventsSupervisor.sources(config([:nats]), %{nats: AnkusaConsole.Events.Nope}) ==
               {:error, "ANKUSA_CONSOLE_EVENTS: nats is not built into this console"}

      assert EventsSupervisor.sources(config([:kafka]), %{}) ==
               {:error, "ANKUSA_CONSOLE_EVENTS: kafka is not built into this console"}
    end
  end

  test "starts one child per source, each with its own config, after creating the tables" do
    key = System.unique_integer([:positive])

    tables = %{
      ring: :"sup_ring_#{key}",
      ids: :"sup_ids_#{key}",
      order: :"sup_order_#{key}",
      stats: :"sup_stats_#{key}"
    }

    intake = Events.intake(tables: tables, poke: fn _ids -> :ok end, instances: fn -> [] end)
    source_config = &%{test: self(), name: &1, intake: intake}

    pid =
      start_supervised!(
        {EventsSupervisor,
         name: :"events_sup_#{key}",
         tables: tables,
         sources: [nats: Fake],
         config: %{nats: source_config.("the nats config"), kafka: :unused}}
      )

    assert_receive {:connected_with, "the nats config"}
    assert [{:nats, child, :worker, _}] = Supervisor.which_children(pid)
    assert is_pid(child)
    assert :ets.info(tables.ring, :size) == 0
    assert [%{source: :nats, status: :connected}] = Events.sources(tables)
  end
end
