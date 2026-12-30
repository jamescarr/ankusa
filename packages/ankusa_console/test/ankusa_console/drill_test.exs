defmodule AnkusaConsole.DrillTest do
  # The drill (`dev/drill.exs`): its runner reports every case and keeps going
  # after one fails, and its helpers reach the fleet the way the suite's do.
  use ExUnit.Case, async: false

  @compile {:no_warn_undefined, [Drill, Drill.Runner]}

  @drill Path.expand("../../dev/drill", __DIR__)

  setup_all do
    Code.require_file(Path.join(@drill, "support.exs"))
    Code.require_file(Path.join(@drill, "runner.exs"))
    :ok
  end

  defp write_cases(dir, cases) do
    for {name, source} <- cases, do: File.write!(Path.join(dir, "case_#{name}.exs"), source)
  end

  defp run(dir, case_env, opts \\ []) do
    {:ok, lines} = Agent.start_link(fn -> [] end)
    emit = fn line -> Agent.update(lines, &[line | &1]) end
    failed = dir |> Drill.Runner.select(case_env) |> Drill.Runner.run([emit: emit] ++ opts)
    {failed, lines |> Agent.get(& &1) |> Enum.reverse()}
  end

  describe "the runner" do
    @tag :tmp_dir
    test "runs every case in name order and keeps going after each kind of failure",
         %{tmp_dir: dir} do
      write_cases(dir, %{
        "a_pass" => ~s|fn -> {:ok, nodes: 2, health: [200, 200], gone: nil, ok: true} end|,
        "b_raise" => ~s|fn -> raise "boom\\n  on two lines" end|,
        "c_throw" => ~s|fn -> throw(:up) end|,
        "d_exit" => ~s|fn -> exit(:gone) end|,
        "e_killed" => ~s|fn -> Process.exit(self(), :kill) end|,
        "f_error" => ~s|fn -> {:error, "the node said no"} end|,
        "g_not_fun" => ~s|:not_a_function|,
        "h_bad_return" => ~s|fn -> :ok end|,
        "i_pass" => ~s|fn -> {:ok, []} end|
      })

      assert {7, lines} = run(dir, "")

      assert lines == [
               "PASS a_pass: nodes=2 health=200,200 gone=nil ok=true",
               "FAIL b_raise: boom on two lines",
               "FAIL c_throw: threw :up",
               "FAIL d_exit: exited: :gone",
               "FAIL e_killed: exited: killed",
               "FAIL f_error: the node said no",
               "FAIL g_not_fun: case_g_not_fun.exs does not evaluate to a function of no arguments",
               "FAIL h_bad_return: returned :ok, not {:ok, facts} or {:error, why}",
               "PASS i_pass:"
             ]
    end

    @tag :tmp_dir
    test "CASE runs the named cases in its order and reports a name with no file",
         %{tmp_dir: dir} do
      write_cases(dir, %{"one" => ~s|fn -> {:ok, n: 1} end|, "two" => ~s|fn -> {:ok, n: 2} end|})

      assert {1, ["PASS two: n=2", "FAIL nope: no such case", "PASS one: n=1"]} =
               run(dir, " two, nope,,one,two")
    end

    @tag :tmp_dir
    test "a case past its deadline fails and the next one runs", %{tmp_dir: dir} do
      write_cases(dir, %{
        "a_slow" => ~s|fn -> Process.sleep(:infinity) end|,
        "b_fast" => ~s|fn -> {:ok, done: true} end|
      })

      assert {1, ["FAIL a_slow: timed out after 100 ms", "PASS b_fast: done=true"]} =
               run(dir, "", timeout_ms: 100)
    end
  end

  describe "the helpers, against the fleet" do
    test "admin/5 and routes/5 send the token they are given" do
      assert Drill.admin(:a, :service, :get, "/v1/config").status == 200
      assert Drill.admin(:b, nil, :get, "/v1/config").status == 401

      assert Drill.admin(:a, :acme_only, :get, "/v1/tenants/globex/rate-limit").status == 403

      assert %{status: 200, body: %{"status" => _}} =
               Drill.routes(:b, :service, :get, "/health")
    end

    test "post_hook/4 posts to a node's ingest port" do
      assert Drill.post_hook(:a, Drill.fresh("drill"), "orders", %{n: 1}).status == 201
    end

    test "stub_node/1 answers as its function says" do
      %{url: url} = Drill.stub_node(fn _conn -> {409, %{error: "policy_conflict"}} end)

      assert %{status: 409, body: %{"error" => "policy_conflict"}} =
               Req.get!(url <> "/v1/anything", retry: false)
    end

    test "eventually/2 returns the first truthy value and raises past its deadline" do
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      assert Drill.eventually(fn -> Agent.get_and_update(counter, &{&1 >= 2 && &1, &1 + 1}) end) ==
               2

      assert_raise RuntimeError, "the condition did not hold within 100 ms", fn ->
        Drill.eventually(fn -> false end, 100)
      end
    end

    test "compose/1 runs docker compose in the package and raises when it fails" do
      assert Drill.compose(["ps", "--services"]) =~ "ankusa-a"

      assert_raise RuntimeError, ~r/^docker compose no-such-command exited/, fn ->
        Drill.compose(["no-such-command"])
      end
    end
  end
end
