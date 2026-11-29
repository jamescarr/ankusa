defmodule Ankusa.Gateway.Telemetry do
  @moduledoc """
  The gateway's half of the `:telemetry` contract: every event it emits is
  `[:ankusa | event]`, the same prefix the rest of the system uses, so one
  handler sees the gateway's events beside a node's. The events themselves and
  their measurements and metadata are documented where they are emitted (for
  the gateway's own series, see `Ankusa.Gateway.Metrics`).
  """

  @doc "Emit a telemetry event under the `[:ankusa, ...]` prefix."
  @spec emit([atom()], map(), map()) :: :ok
  def emit(event, measurements, meta) do
    :telemetry.execute([:ankusa | event], measurements, meta)
  end
end
