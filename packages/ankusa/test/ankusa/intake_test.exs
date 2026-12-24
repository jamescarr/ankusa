defmodule Ankusa.IntakeTest do
  @moduledoc """
  The intake adapter registry: `intake.type` is resolved through the
  `:ankusa_intake_adapters` env each application declares, so core names no
  adapter.
  """

  # The registry caches in :persistent_term and one test rewrites an app's env.
  use ExUnit.Case, async: false

  alias Ankusa.{Config, Intake}

  test "the adapters an application declares are found by type" do
    assert Intake.adapters()[:memory] == Ankusa.Intake.Memory
  end

  test "an undeclared type is refused at boot, naming what is declared" do
    config = %{Config.new(wal: :disk, intake: %{type: :nope}) | wal: :dual}

    assert_raise ArgumentError,
                 ~r/intake\.type: :nope names no intake adapter \(known: .*:memory/,
                 fn -> Intake.validate_config!(config) end
  end

  test "two applications declaring one type for different modules are refused" do
    on_exit(fn -> Application.delete_env(:logger, :ankusa_intake_adapters) end)
    Application.put_env(:logger, :ankusa_intake_adapters, memory: Some.Other)

    assert_raise ArgumentError, ~r/intake type :memory is declared by both/, fn ->
      Intake.adapters()
    end
  end
end
