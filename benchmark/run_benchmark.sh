#!/usr/bin/env bash
# Entry point: run one Milestone 3 experiment on the VM with the Kit Driver's Python environment.
#   benchmark/run_benchmark.sh --workload uc10 --sf 3 --run-id run-001 [--stages ...] [--executor-cores N]
# See benchmark/run_benchmark.py (--help) for stages, timing scope and output layout.
set -euo pipefail
project="${TPCX_PROJECT_HOME:-$(cd "$(dirname "$0")/.." && pwd)}"
export TPCX_PROJECT_HOME="$project"
exec "$project/kit/lib/python-venv/bin/python" "$project/benchmark/run_benchmark.py" "$@"
