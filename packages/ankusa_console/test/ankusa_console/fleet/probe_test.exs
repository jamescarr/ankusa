defmodule AnkusaConsole.Fleet.ProbeTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Api.Error
  alias AnkusaConsole.Credential
  alias AnkusaConsole.Fleet.Probe

  defmodule Answers do
    @moduledoc false
    # A probe that returns what its state says.
    def run(_node, _credential, answer), do: answer
  end

  @node %{id: "a", scheme: "http", host: "127.0.0.1", port: 1}

  defp run(answer), do: Probe.run(Answers, @node, Credential.service(nil), answer)

  test "the three shapes pass through as they are" do
    error = Error.unreachable("a", :econnrefused)

    assert run({:ok, %{checked_at_ms: 1, last_error: nil}, :s}) ==
             {:ok, %{checked_at_ms: 1, last_error: nil}, :s}

    assert run({:unauthorized, %{}, :s}) == {:unauthorized, %{}, :s}
    assert run({:unanswered, error, :s}) == {:unanswered, error, :s}
  end

  test "a field a probe may not set, or another shape, raises" do
    assert_raise ArgumentError, ~r/may not: \[:status\]/, fn ->
      run({:ok, %{status: :healthy}, :s})
    end

    assert_raise ArgumentError, ~r/returned neither/, fn -> run({:unanswered, :timeout, :s}) end
    assert_raise ArgumentError, ~r/returned neither/, fn -> run(:ok) end
  end
end
