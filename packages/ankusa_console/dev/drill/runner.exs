defmodule Drill.Runner do
  @moduledoc """
  Runs the console drill's cases (`dev/drill.exs`): which cases, each in a
  process of its own, and the one line each prints.

  A case file (`dev/drill/case_<name>.exs`) evaluates to a function of no
  arguments that returns `{:ok, facts}` (a keyword list) or `{:error, why}`.
  A raise, a throw, an exit, the case's process dying, or running past the
  timeout fails it, and the cases after it still run. A stub node a case
  started stops with the case's process.
  """

  @default_timeout_ms 300_000

  @doc "Run the cases `CASE` names, or every one; halt with status 1 when any failed."
  def main do
    timeout = String.to_integer(System.get_env("CASE_TIMEOUT_MS", "#{@default_timeout_ms}"))
    failed = __DIR__ |> select(System.get_env("CASE", "")) |> run(timeout_ms: timeout)
    if failed > 0, do: System.halt(1)
  end

  @doc """
  The cases to run as `{name, file}`: every `case_*.exs` of `dir` in name
  order when `case_env` names none, else the names it lists (comma-separated)
  in the order given, with `nil` for a name that has no file, so it is reported
  rather than skipped.
  """
  def select(dir, case_env) do
    available =
      dir
      |> Path.join("case_*.exs")
      |> Path.wildcard()
      |> Map.new(&{&1 |> Path.basename(".exs") |> String.replace_prefix("case_", ""), &1})

    case case_env |> String.split(",") |> Enum.map(&String.trim/1) |> Enum.reject(&(&1 == "")) do
      [] -> Enum.sort(available)
      names -> names |> Enum.uniq() |> Enum.map(&{&1, Map.get(available, &1)})
    end
  end

  @doc """
  Run `selected` one after another and emit each case's line as it ends.
  Returns how many failed. Options: `:timeout_ms` per case (#{@default_timeout_ms}),
  `:emit`, the function given each line (`IO.puts/1`).
  """
  def run(selected, opts \\ []) do
    timeout = Keyword.get(opts, :timeout_ms, @default_timeout_ms)
    emit = Keyword.get(opts, :emit, &IO.puts/1)

    Enum.count(selected, fn {name, file} ->
      outcome = if file, do: run_case(file, timeout), else: {:error, "no such case"}
      emit.(line(name, outcome))
      match?({:error, _}, outcome)
    end)
  end

  @doc "A case's line: `PASS <name>: k=v …` or `FAIL <name>: <why>`, on one line."
  def line(name, {:ok, facts}) do
    "PASS #{name}:" <> Enum.map_join(facts, "", fn {key, value} -> " #{key}=#{value(value)}" end)
  end

  def line(name, {:error, why}) do
    why = if is_binary(why), do: why, else: inspect(why)
    "FAIL #{name}: " <> (why |> String.split(~r/\s*\n\s*/, trim: true) |> Enum.join(" "))
  end

  defp run_case(file, timeout) do
    parent = self()
    tag = make_ref()
    {pid, monitor} = spawn_monitor(fn -> send(parent, {tag, evaluate(file)}) end)

    receive do
      {^tag, outcome} ->
        Process.demonitor(monitor, [:flush])
        outcome

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        {:error, "exited: #{Exception.format_exit(reason)}"}
    after
      timeout ->
        Process.exit(pid, :kill)
        Process.demonitor(monitor, [:flush])
        {:error, "timed out after #{timeout} ms"}
    end
  end

  defp evaluate(file) do
    {fun, _binding} = Code.eval_file(file)

    unless is_function(fun, 0) do
      raise "#{Path.basename(file)} does not evaluate to a function of no arguments"
    end

    case fun.() do
      {:ok, facts} when is_list(facts) ->
        if Keyword.keyword?(facts),
          do: {:ok, facts},
          else: {:error, "facts must be a keyword list, got #{inspect(facts)}"}

      {:error, why} ->
        {:error, why}

      other ->
        {:error, "returned #{inspect(other)}, not {:ok, facts} or {:error, why}"}
    end
  rescue
    e -> {:error, Exception.message(e)}
  catch
    :throw, value -> {:error, "threw #{inspect(value)}"}
    :exit, reason -> {:error, "exited: #{Exception.format_exit(reason)}"}
  end

  defp value(list) when is_list(list), do: Enum.map_join(list, ",", &value/1)
  defp value(nil), do: "nil"
  defp value(v) when is_binary(v), do: v
  defp value(v) when is_atom(v) or is_number(v), do: to_string(v)
  defp value(v), do: inspect(v)
end
