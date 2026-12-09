defmodule AnkusaServer.SoakGateTest do
  @moduledoc """
  The soak's memory gate (`scripts/soak-gate.sh`) against a recorded run: what
  the nightly takes an hour to say, in milliseconds.

  `test/fixtures/soak/healthy_0_8_0.csv` is a real run with nothing leaking: the
  0.8.0 image on four CPUs under the soak's load (200 req/s, 64 workers, 1 KiB
  bodies) for 33 minutes, sampled every 15 s. `rss_kb` is the VM's resident
  memory, and the two store columns were read from RocksDB in the same instant
  (`rocksdb.block-cache-usage`, and `rocksdb.size-all-mem-tables` over every
  column family). The block cache fills from empty to its 64 MiB in the first 17
  minutes, which is what the gate read as a leak while it compared raw RSS (the
  nightly's `FAIL: rss grew` from October to December 2026).
  """

  use ExUnit.Case, async: true

  @gate Path.expand("../../scripts/soak-gate.sh", __DIR__)
  @fixture Path.expand("../fixtures/soak/healthy_0_8_0.csv", __DIR__)
  @header "elapsed_s,rss_kb,dlq_rows,claim_leases,block_cache_bytes,memtable_bytes"

  # The recorded run, one tuple per sample:
  # `{elapsed_s, rss_kb, dlq_rows, claim_leases, block_cache_bytes, memtable_bytes}`.
  defp recorded do
    [@header | rows] = @fixture |> File.read!() |> String.split("\n", trim: true)

    Enum.map(rows, fn row ->
      row |> String.split(",") |> Enum.map(&String.to_integer/1) |> List.to_tuple()
    end)
  end

  # Runs the gate on `rows`: `{exit_status, stdout_and_stderr}`.
  defp gate(rows, env \\ [], args \\ []) do
    path = Path.join(System.tmp_dir!(), "soak-gate-#{System.unique_integer([:positive])}.csv")
    on_exit(fn -> File.rm(path) end)
    body = Enum.map_join(rows, "\n", fn row -> row |> Tuple.to_list() |> Enum.join(",") end)
    File.write!(path, @header <> "\n" <> body <> "\n")

    {output, status} =
      System.cmd("bash", [@gate] ++ args ++ [path], env: env, stderr_to_stdout: true)

    {status, output}
  end

  # `{less the pools, with them}` from the summary's `rss growth` line.
  defp growth(output) do
    [_, net, raw] = Regex.run(~r/^rss growth   (\S+) less [^,]+, (\S+) with them$/m, output)
    {String.to_float(net), String.to_float(raw)}
  end

  # The run with `kb` more resident memory per sample: 256 kB every 15 s is 1 MiB a minute.
  defp leaking(rows, kb) do
    for {{t, rss, dlq, leases, cache, memtable}, i} <- Enum.with_index(rows) do
      {t, rss + kb * i, dlq, leases, cache, memtable}
    end
  end

  test "the recorded run passes, though its lowest RSS sample climbs by a fifth" do
    rows = recorded()

    # What the gate compared until 0.8.0: the floor of the second sixth of the
    # samples against the floor of the last.
    rss = Enum.map(rows, &elem(&1, 1))
    sixth = div(length(rss), 6)
    floor_growth = Enum.min(Enum.take(rss, -sixth)) / Enum.min(Enum.slice(rss, sixth, sixth)) - 1
    assert floor_growth > 0.15

    assert {0, output} = gate(rows)
    assert {net, _raw} = growth(output)
    assert net < 0.03
    assert output =~ "(median of samples 67-88)"
    assert output =~ "(median of samples 111-132)"
    assert output =~ "block cache  66963999 bytes at most (limit 67108864)"
    assert output =~ "memtables    97142784 bytes at most (limit 268435456)"
    refute output =~ "FAIL"
  end

  test "a block cache that fills half as fast moves the raw growth, not the verdict" do
    rows = recorded()
    cache_at = rows |> Enum.with_index(1) |> Map.new(fn {row, i} -> {i, elem(row, 4)} end)

    # Sample i holds what sample i/2 held, and resident memory follows it.
    slow =
      for {{t, rss, dlq, leases, cache, memtable}, i} <- Enum.with_index(rows, 1) do
        slower = Map.fetch!(cache_at, div(i + 1, 2))
        {t, rss - div(cache, 1024) + div(slower, 1024), dlq, leases, slower, memtable}
      end

    assert {0, output} = gate(slow)
    assert {net, raw} = growth(output)
    assert raw > 0.05
    assert net < 0.03
  end

  test "store gauges a sample older than the RSS beside them do not change the verdict" do
    rows = recorded()

    stale =
      Enum.zip_with(rows, [hd(rows) | rows], fn {t, rss, dlq, leases, _, _}, previous ->
        {t, rss, dlq, leases, elem(previous, 4), elem(previous, 5)}
      end)

    assert {0, output} = gate(stale)
    assert {net, _raw} = growth(output)
    assert net < 0.04
  end

  test "a leak of 1 MiB a minute fails, and is named" do
    assert {1, output} = gate(leaking(recorded(), 256))
    assert output =~ ~r/^FAIL: rss grew 0\.0\d+ > 0\.05 /m
  end

  test "a pool over its ceiling fails: what the gate sets aside is bounded" do
    assert {1, output} = gate(recorded(), [{"MAX_BLOCK_CACHE_BYTES", "33554432"}])
    assert output =~ "FAIL: ankusa_store_block_cache_bytes reached 66963999 > 33554432"

    assert {1, output} = gate(recorded(), [{"MAX_MEMTABLE_BYTES", "67108864"}])
    assert output =~ "FAIL: ankusa_store_memtable_bytes reached 97142784 > 67108864"
  end

  test "a DLQ or a lease count that is higher late than early fails" do
    rows = recorded()
    last = length(rows) - 1

    assert {1, output} = gate(List.update_at(rows, last, &put_elem(&1, 2, 3)))
    assert output =~ "FAIL: ankusa_dlq_rows grew from 0 to 3"

    assert {1, output} = gate(List.update_at(rows, last, &put_elem(&1, 3, 2)))
    assert output =~ "FAIL: ankusa_claim_leases grew from 0 to 2"
  end

  test "fewer than six samples is a failure, not a pass" do
    assert {1, output} = gate(Enum.take(recorded(), 5))
    assert output =~ "FAIL: only 5 samples (need 6+)"
  end

  test "--json prints the numbers soak.json carries and judges nothing" do
    assert {0, output} = gate(leaking(recorded(), 256), [], ["--json"])

    assert %{
             "samples" => 132,
             "rss_net_growth" => net,
             "block_cache_bytes_max" => 66_963_999,
             "memtable_bytes_max" => 97_142_784
           } = JSON.decode!("{" <> String.trim(output) <> "}")

    assert net > 0.05
  end
end
