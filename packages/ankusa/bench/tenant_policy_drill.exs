# The tenant policy drill (ANKUSA_TENANT_PLAN.md, DRL-1): one self-asserting
# script over the real routers, one case per bullet.
#
#     MIX_ENV=test mix run bench/tenant_policy_drill.exs               # every case
#     CASE=harness MIX_ENV=test mix run bench/tenant_policy_drill.exs  # one
#     CASE=a,b MIX_ENV=test mix run bench/tenant_policy_drill.exs      # several
#
# It loads `bench/tenant_drill/support.exs` (`Bench.TenantDrill`: boot an edge
# node, post a hook through `Ankusa.Edge.Router`, call `Ankusa.Admin.Router`,
# read what the sink delivered, what the store holds, a metric), then runs
# every `bench/tenant_drill/case_<name>.exs` in name order, or the cases `CASE`
# names (comma-separated, without `case_` and `.exs`), in the order given.
#
# A case file evaluates to a function of no arguments that returns
# `{:ok, facts}` (a keyword list) or `{:error, why}`, and starts and stops its
# own instances. A case runs in a process of its own; a raise, a throw, an exit
# or `CASE_TIMEOUT_MS` (default 300 000) fails it, and the cases after it still
# run. Whatever instances it left running are stopped and their data removed
# before the next case starts. One line per case:
#
#     PASS <name>: k1=v1 k2=v2 …   (the facts in their order; a list joined with commas)
#     FAIL <name>: <why>
#
# A `CASE` that names no file is `FAIL <name>: no such case`. Exits 1 when any
# case failed, else 0. `mise run bench:tenants` (and so CI's `bench-tenant`
# job) runs every case.

Logger.configure(level: :error)

Code.require_file("tenant_drill/support.exs", __DIR__)

defmodule Bench.TenantDrill.Runner do
  @dir Path.join(__DIR__, "tenant_drill")

  def main do
    Bench.TenantDrill.start()
    timeout = String.to_integer(System.get_env("CASE_TIMEOUT_MS", "300000"))

    failed =
      selected()
      |> Enum.map(fn {name, file} ->
        outcome = if file, do: run(file, timeout), else: {:error, "no such case"}
        Bench.TenantDrill.reap()
        IO.puts(line(name, outcome))
        outcome
      end)
      |> Enum.count(&match?({:error, _}, &1))

    if failed > 0, do: System.halt(1)
  end

  # Every case in name order, or the ones `CASE` names; a name without a file
  # is kept with `nil`, so it is reported rather than skipped.
  defp selected do
    available =
      @dir
      |> Path.join("case_*.exs")
      |> Path.wildcard()
      |> Map.new(&{&1 |> Path.basename(".exs") |> String.replace_prefix("case_", ""), &1})

    case System.get_env("CASE", "")
         |> String.split(",", trim: true)
         |> Enum.map(&String.trim/1) do
      [] -> Enum.sort(available)
      names -> names |> Enum.reject(&(&1 == "")) |> Enum.uniq() |> Enum.map(&{&1, available[&1]})
    end
  end

  defp run(file, timeout) do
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

  defp line(name, {:ok, facts}) do
    "PASS #{name}: " <> Enum.map_join(facts, " ", fn {k, v} -> "#{k}=#{value(v)}" end)
  end

  defp line(name, {:error, why}) do
    why = if is_binary(why), do: why, else: inspect(why)
    "FAIL #{name}: " <> (why |> String.split(~r/\s*\n\s*/, trim: true) |> Enum.join(" "))
  end

  defp value(list) when is_list(list), do: Enum.map_join(list, ",", &value/1)
  defp value(v) when is_binary(v), do: v
  defp value(v) when is_atom(v) or is_number(v), do: to_string(v)
  defp value(v), do: inspect(v)
end

Bench.TenantDrill.Runner.main()
