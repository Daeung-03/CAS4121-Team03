#!/usr/bin/env bash
# Sequential experiment queue on the VM (never runs two measured workloads at once).
# usage: benchmark/run_queue.sh <queue-file>   — each non-comment line = arguments for run_benchmark.py
# A failed experiment is recorded in its run directory and the queue continues with the next line.
# Progress: experiments/logs/benchmark_progress.log ; queue log: experiments/logs/queue-<name>.log
# Create the file experiments/STOP_QUEUE to stop after the running experiment.
set -uo pipefail
project="${TPCX_PROJECT_HOME:-$(cd "$(dirname "$0")/.." && pwd)}"
queue="${1:?queue file}"
mkdir -p "$project/experiments/logs"
log="$project/experiments/logs/queue-$(basename "$queue" .txt).log"
while IFS= read -r line || [[ -n "$line" ]]; do
  [[ -z "${line// }" || "$line" =~ ^# ]] && continue   # skip blank lines and comment lines (regex ^#: starts with "#")
  if [[ -e "$project/experiments/STOP_QUEUE" ]]; then echo "$(date -Is) STOP_QUEUE present, stopping" >> "$log"; break; fi
  echo "$(date -Is) BEGIN $line" >> "$log"
  # shellcheck disable=SC2086
  "$project/benchmark/run_benchmark.sh" $line >> "$log" 2>&1
  echo "$(date -Is) END rc=$? $line" >> "$log"
  sleep 20   # let YARN release containers and the page cache settle between experiments
done < "$queue"
echo "$(date -Is) QUEUE DONE" >> "$log"
