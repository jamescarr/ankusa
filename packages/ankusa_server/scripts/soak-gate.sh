#!/usr/bin/env bash
#
# The memory half of the soak gate: reads the samples a soak took and decides
# whether the node's memory was flat. soak.sh runs it on its own samples;
# test/ankusa_server/soak_gate_test.exs runs it on a recorded run.
#
#   packages/ankusa_server/scripts/soak-gate.sh soak-out/samples.csv
#   packages/ankusa_server/scripts/soak-gate.sh --json soak-out/samples.csv
#
# samples.csv is a header line and one row per sample:
#
#   elapsed_s,rss_kb,dlq_rows,claim_leases,block_cache_bytes,memtable_bytes
#
# Without a flag it prints the summary lines and exits 1 with one `FAIL:` line
# on stderr per failed check. With --json it prints the same numbers as
# `"key":value` pairs for soak.json and judges nothing.
#
# The checks:
#
#   - Resident memory grew by at most MAX_RSS_GROWTH (0.05) from the fourth
#     sixth of the samples to the last sixth: the median of each window, of
#     rss_kb less the store's block cache and memtables.
#   - The block cache never held more than MAX_BLOCK_CACHE_BYTES and the
#     memtables never more than MAX_MEMTABLE_BYTES, so what is subtracted is
#     bounded and cannot hide a leak.
#   - `dlq_rows` and `claim_leases` were no higher in the last sixth than in the
#     second (the highest sample of each).
#
# Why less the block cache and the memtables: both are RocksDB memory outside
# the Erlang VM with a fixed ceiling, and neither says anything about a leak.
# The block cache (`queue.rocksdb.block_cache_bytes`, 64 MiB) starts empty and
# only fills: every flush of the 64 MiB `hooks` memtable leaves the newest hooks
# to be read back from a table file once, and their blocks stay cached until the
# cache is full. At the nightly's 200 req/s that takes 15 to 30 minutes and adds
# 64 MiB, about 15 % of the container's resident memory, which read as a leak
# for as long as the gate compared raw RSS. The memtables are a sawtooth of up
# to 100 MiB (they fill and flush every few minutes). Less the two, resident
# memory still climbs during warm-up and is level after it. On the CI runner the
# median of RSS less the two pools was 289, 296, 310, 320, 322 and 321 MB over
# the six sixths of an hour: up 11 % over the first 40 minutes, level from there,
# while `ankusa_vm_memory_bytes` stayed flat at 133-137 MB, so the climb is memory
# outside `:erlang.memory/0` and outside the two pools. What it is has not been
# measured there (RocksDB's table readers held at most 0.12 MB in a 25-minute
# run on a workstation, where the same load was level within 4 % from its first
# window). That is why the baseline is the fourth sixth and not the second, and
# the margin left is about one more sixth of warm-up (the third to fourth sixth
# rose 3.1 %, the limit is 5 %).
#
# Medians, not floors or means: the two gauges are up to `admin.gauge_interval_ms`
# (15 s) older than the RSS sample beside them, so a sample taken across a flush
# is off by that memtable, and the median of a window ignores it.
#
# Env knobs:
#
#   MAX_RSS_GROWTH=0.05              allowed growth, fourth sixth to last sixth
#   MAX_BLOCK_CACHE_BYTES=67108864   `queue.rocksdb.block_cache_bytes` (soak.sh
#                                    passes the running node's own value)
#   MAX_MEMTABLE_BYTES=268435456     the store's fixed `db_write_buffer_size`
set -euo pipefail

mode=summary
if [ "${1:-}" = "--json" ]; then
  mode=json
  shift
fi
SAMPLES="${1:?usage: soak-gate.sh [--json] SAMPLES_CSV}"
[ -f "$SAMPLES" ] || { echo "FAIL: no samples file at $SAMPLES" >&2; exit 1; }

exec awk -F, \
  -v mode="$mode" \
  -v max_growth="${MAX_RSS_GROWTH:-0.05}" \
  -v max_cache="${MAX_BLOCK_CACHE_BYTES:-67108864}" \
  -v max_memtable="${MAX_MEMTABLE_BYTES:-268435456}" '
  # Sorts a[1..n] in place and returns its median, as an integer.
  function median(a, n,    i, j, t) {
    for (i = 2; i <= n; i++) {
      t = a[i]
      for (j = i - 1; j >= 1 && a[j] > t; j--) a[j + 1] = a[j]
      a[j + 1] = t
    }
    return (n % 2) ? a[(n + 1) / 2] : int((a[n / 2] + a[n / 2 + 1]) / 2)
  }
  # Median of v[from..to].
  function window(v, from, to,    k, tmp, i) {
    k = 0
    for (i = from; i <= to; i++) tmp[++k] = v[i]
    return median(tmp, k)
  }
  # Highest of v[from..to].
  function ceiling(v, from, to,    m, i) {
    m = v[from]
    for (i = from + 1; i <= to; i++) if (v[i] > m) m = v[i]
    return m
  }
  # The summary is on stdout and the verdict on stderr: flush, so the two reach
  # a log in the order they were written.
  function problem(text) {
    fflush()
    print "FAIL: " text > "/dev/stderr"
    failed = 1
  }
  NR == 1 { next }
  NF >= 6 {
    n++
    rss[n] = $2 + 0
    dlq[n] = $3 + 0
    leases[n] = $4 + 0
    cache[n] = $5 + 0
    memtable[n] = $6 + 0
    net[n] = rss[n] - int((cache[n] + memtable[n]) / 1024)
  }
  END {
    if (n < 6) {
      print "FAIL: only " n + 0 " samples (need 6+): raise DURATION or lower SAMPLE_INTERVAL" > "/dev/stderr"
      exit 1
    }
    w = int(n / 6)
    e1 = 3 * w + 1; e2 = 4 * w
    l1 = n - w + 1; l2 = n
    raw_early = window(rss, e1, e2); raw_late = window(rss, l1, l2)
    net_early = window(net, e1, e2); net_late = window(net, l1, l2)
    raw_growth = raw_early > 0 ? raw_late / raw_early - 1 : 0
    net_growth = net_early > 0 ? net_late / net_early - 1 : 0
    cache_max = ceiling(cache, 1, n)
    memtable_max = ceiling(memtable, 1, n)
    dlq_early = ceiling(dlq, w + 1, 2 * w); dlq_late = ceiling(dlq, l1, l2)
    leases_early = ceiling(leases, w + 1, 2 * w); leases_late = ceiling(leases, l1, l2)

    if (mode == "json") {
      printf "\"samples\":%d,\"rss_early_kb\":%d,\"rss_late_kb\":%d,\"rss_growth\":%.4f,", n, raw_early, raw_late, raw_growth
      printf "\"rss_net_early_kb\":%d,\"rss_net_late_kb\":%d,\"rss_net_growth\":%.4f,", net_early, net_late, net_growth
      printf "\"block_cache_bytes_max\":%.0f,\"memtable_bytes_max\":%.0f,", cache_max, memtable_max
      printf "\"dlq_rows_early\":%d,\"dlq_rows_late\":%d,\"claim_leases_early\":%d,\"claim_leases_late\":%d\n", dlq_early, dlq_late, leases_early, leases_late
      exit 0
    }

    printf "rss early    %d kB, %d kB less the block cache and memtables (median of samples %d-%d)\n", raw_early, net_early, e1, e2
    printf "rss late     %d kB, %d kB less the block cache and memtables (median of samples %d-%d)\n", raw_late, net_late, l1, l2
    printf "rss growth   %.4f less the block cache and memtables (limit %s), %.4f with them\n", net_growth, max_growth, raw_growth
    printf "block cache  %.0f bytes at most (limit %.0f)\n", cache_max, max_cache
    printf "memtables    %.0f bytes at most (limit %.0f)\n", memtable_max, max_memtable
    printf "dlq rows     %d early, %d late (late may not exceed early)\n", dlq_early, dlq_late
    printf "claim leases %d early, %d late (late may not exceed early)\n", leases_early, leases_late

    if (net_growth > max_growth + 0)
      problem(sprintf("rss grew %.4f > %s (resident memory less the block cache and memtables, samples %d-%d to %d-%d)", net_growth, max_growth, e1, e2, l1, l2))
    if (cache_max > max_cache + 0)
      problem(sprintf("ankusa_store_block_cache_bytes reached %.0f > %.0f: the block cache is over its capacity", cache_max, max_cache))
    if (memtable_max > max_memtable + 0)
      problem(sprintf("ankusa_store_memtable_bytes reached %.0f > %.0f: the memtables are over the store'"'"'s write buffer ceiling", memtable_max, max_memtable))
    if (dlq_late > dlq_early)
      problem(sprintf("ankusa_dlq_rows grew from %d to %d: the DLQ is not flat", dlq_early, dlq_late))
    if (leases_late > leases_early)
      problem(sprintf("ankusa_claim_leases grew from %d to %d: leases are not flat", leases_early, leases_late))
    exit failed
  }
' "$SAMPLES"
