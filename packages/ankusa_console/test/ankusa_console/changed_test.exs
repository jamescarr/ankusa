defmodule AnkusaConsole.ChangedTest do
  # Each test has its own table and topic.
  use ExUnit.Case, async: true

  alias AnkusaConsole.Changed

  setup do
    key = System.unique_integer([:positive])

    owner =
      start_supervised!({Agent, fn -> Changed.create_table(:"changed_test_#{key}") end})

    topic = "changed-test-#{key}"
    :ok = Changed.subscribe(topic)
    %{opts: [table: Agent.get(owner, & &1), topic: topic]}
  end

  defp drain(acc \\ []) do
    receive do
      {:changed, _kind, _key} = message -> drain([message | acc])
    after
      100 -> Enum.reverse(acc)
    end
  end

  test "ten broadcasts of one key in a window deliver one message", %{opts: opts} do
    for _ <- 1..10, do: assert(Changed.broadcast(:tenant, "acme", opts) == :ok)
    assert drain() == [{:changed, :tenant, "acme"}]
  end

  test "another key and another kind are their own", %{opts: opts} do
    Changed.broadcast(:tenant, "acme", opts)
    Changed.broadcast(:tenant, "globex", opts)
    Changed.broadcast(:route, "acme", opts)
    Changed.broadcast(:tenant, "acme", opts)

    assert drain() == [
             {:changed, :tenant, "acme"},
             {:changed, :tenant, "globex"},
             {:changed, :route, "acme"}
           ]
  end

  test "after the window the key is sent again", %{opts: opts} do
    Changed.broadcast(:tenant, "acme", opts)
    Process.sleep(520)
    Changed.broadcast(:tenant, "acme", opts)
    assert drain() == [{:changed, :tenant, "acme"}, {:changed, :tenant, "acme"}]
  end

  test "of fifty callers racing on one key, one sends", %{opts: opts} do
    1..50
    |> Task.async_stream(fn _ -> Changed.broadcast(:source, {"acme", "billing"}, opts) end,
      max_concurrency: 50
    )
    |> Stream.run()

    assert drain() == [{:changed, :source, {"acme", "billing"}}]
  end

  test "a full table sends a new key as :all, and makes room once the window passed",
       %{opts: opts} do
    table = opts[:table]
    now = System.monotonic_time(:millisecond)
    :ets.insert(table, for(n <- 1..10_000, do: {{:tenant, "t#{n}"}, now}))

    Changed.broadcast(:tenant, "new", opts)
    Changed.broadcast(:tenant, "newer", opts)
    assert drain() == [{:changed, :tenant, :all}]
    assert :ets.info(table, :size) <= 10_002

    Process.sleep(520)
    Changed.broadcast(:tenant, "late", opts)
    assert drain() == [{:changed, :tenant, "late"}]
    assert :ets.info(table, :size) < 10
  end
end
