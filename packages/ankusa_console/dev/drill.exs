# The console drill (ANKUSA_CONSOLE_PLAN.md, DRL-1): one self-asserting script
# over the real fleet of docker-compose.yml, one case per bullet.
#
#     docker compose up -d --wait && mix run --no-start dev/seed.exs
#     mix run dev/drill.exs                    # every case
#     CASE=harness mix run dev/drill.exs       # one
#     CASE=a,b mix run dev/drill.exs           # several, in the order given
#
# It loads `dev/drill/support.exs` (`Drill`: raw requests to nodes `:a` and
# `:b` under one of the fleet's tokens, `fresh/1`, `eventually/2`,
# `post_hook/4`, `stub_node/1`, `compose/1`), then runs every
# `dev/drill/case_<name>.exs` in name order, or the cases `CASE` names
# (comma-separated, without `case_` and `.exs`).
#
# A case file evaluates to a function of no arguments that returns
# `{:ok, facts}` (a keyword list) or `{:error, why}`. It runs in a process of
# its own; a raise, a throw, an exit or `CASE_TIMEOUT_MS` (default 300 000)
# fails it, and the cases after it still run. A case puts back what it changes
# on the fleet. One line per case:
#
#     PASS <name>: k1=v1 k2=v2 …   (the facts in their order; a list joined with commas)
#     FAIL <name>: <why>
#
# A `CASE` that names no file is `FAIL <name>: no such case`. Exits 1 when any
# case failed, else 0.

Logger.configure(level: :error)

Code.require_file("drill/support.exs", __DIR__)
Code.require_file("drill/runner.exs", __DIR__)

Drill.Runner.main()
