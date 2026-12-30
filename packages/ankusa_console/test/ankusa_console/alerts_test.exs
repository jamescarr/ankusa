defmodule AnkusaConsole.AlertsTest do
  use ExUnit.Case, async: true

  alias AnkusaConsole.Alerts

  setup do
    key = System.unique_integer([:positive])
    name = :"alerts_#{key}"
    topic = "alerts-#{key}"
    start_supervised!({Alerts, name: name, topic: topic, max_keys: 3})
    :ok = Alerts.subscribe(topic)
    %{name: name}
  end

  defp alert(subject, time \\ "2026-12-30T10:00:00Z"),
    do: %{type: "io.ankusa.tenant.suspended", subject: subject, time: time, node_id: "a"}

  test "one message per type, subject and time", %{name: name} do
    assert Alerts.raise(alert("acme"), name) == :raised
    assert Alerts.raise(%{alert("acme") | node_id: "b"}, name) == :duplicate
    assert_receive {:alert, %{type: "io.ankusa.tenant.suspended", subject: "acme", node_id: "a"}}
    refute_receive {:alert, _}, 50

    assert Alerts.raise(alert("acme", "2026-12-30T10:00:01Z"), name) == :raised
    assert_receive {:alert, %{time: "2026-12-30T10:00:01Z"}}
  end

  test "racing raises of one key deliver one message", %{name: name} do
    1..20
    |> Enum.map(fn _ -> Task.async(fn -> Alerts.raise(alert("globex"), name) end) end)
    |> Task.await_many()
    |> Enum.frequencies()
    |> then(&assert(&1 == %{raised: 1, duplicate: 19}))

    assert_receive {:alert, %{subject: "globex"}}
    refute_receive {:alert, _}, 50
  end

  test "past the kept keys the oldest is forgotten", %{name: name} do
    for subject <- ~w(t1 t2 t3 t4), do: :raised = Alerts.raise(alert(subject), name)

    assert Alerts.raise(alert("t4"), name) == :duplicate
    assert Alerts.raise(alert("t1"), name) == :raised
  end

  test "only the lifecycle types an operator must see", %{name: name} do
    assert "io.ankusa.instance.restored" in Alerts.types()
    assert length(Alerts.types()) == 6

    assert_raise FunctionClauseError, fn ->
      Alerts.raise(%{alert("acme") | type: "io.ankusa.route.created"}, name)
    end
  end
end
