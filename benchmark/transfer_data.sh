#!/usr/bin/env bash
# Host -> VM transfer of one generated dataset or of the UC02 holdout (runs on the macOS host).
#
# usage: benchmark/transfer_data.sh <uc02|uc10> <sf>     dataset  $TPCX_DATA_ROOT/data/sf<sf>/<workload>/
#        benchmark/transfer_data.sh holdout               holdout  $TPCX_DATA_ROOT/holdout/uc02-holdout-m3/
#
# environment:
#   TPCX_VM           ssh target of the VM, e.g. user@vm-address                         (required)
#   TPCX_VM_PROJECT   project directory on the VM, relative to the VM home or absolute   (default: tpcx-ai-team3)
#   TPCX_DATA_ROOT    host data root                                (default: <repo>/experiments/datasets)
#
# The Kit's dir2seq only accepts paths inside the Kit directory, so data goes to <vm project>/kit/output/m3/.
# Timing scope: rsync start -> exit on the host clock. One row per transfer is appended to
# $TPCX_DATA_ROOT/transfer/transfer.csv. Existing files on the VM are never overwritten or deleted (--ignore-existing).
# After the copy, the number of files and the total bytes on the VM are compared with the host copy.
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
vm="${TPCX_VM:?set TPCX_VM=user@host of the VM}"
vm_project="${TPCX_VM_PROJECT:-tpcx-ai-team3}"
data_root="${TPCX_DATA_ROOT:-$repo/experiments/datasets}"

if [[ "${1:-}" == "holdout" ]]; then
  wl=uc02; sf=holdout
  src="$data_root/holdout/uc02-holdout-m3/"
  dst="$vm_project/kit/output/m3/holdout/uc02-holdout-m3/"
else
  wl="${1:?usage: transfer_data.sh <uc02|uc10> <sf> | holdout}"; sf="${2:?scale factor}"
  src="$data_root/data/sf${sf}/${wl}/"
  dst="$vm_project/kit/output/m3/sf${sf}/${wl}/"
fi
[[ -d "$src" ]] || { echo "not found: $src"; exit 1; }
out="$data_root/transfer"
mkdir -p "$out"
[[ -f "$out/transfer.csv" ]] || echo "workload,sf,start_iso,end_iso,wall_s,bytes,files,exit_code,method" > "$out/transfer.csv"

count_local() { find "$src" -type f -not -path "*.failed-attempt*" "$@"; }
bytes=$(count_local -exec stat -f %z {} + 2>/dev/null | awk '{s+=$1} END {print s+0}')
[[ "$bytes" == 0 ]] && bytes=$(count_local -printf '%s\n' | awk '{s+=$1} END {print s+0}')   # GNU find fallback
files=$(count_local | wc -l | tr -d ' ')

ssh "$vm" "mkdir -p '$dst'"
start_iso=$(date +%Y-%m-%dT%H:%M:%S%z); t0=$(python3 -c 'import time;print(time.time())')
set +e
rsync -a --ignore-existing --exclude "*.failed-attempt*" "$src" "$vm:$dst" > "$out/rsync-${wl}-sf${sf}.log" 2>&1
rc=$?
set -e
t1=$(python3 -c 'import time;print(time.time())'); end_iso=$(date +%Y-%m-%dT%H:%M:%S%z)
wall=$(python3 -c "print(round($t1-$t0,3))")
echo "$wl,$sf,$start_iso,$end_iso,$wall,$bytes,$files,$rc,rsync-a-over-ssh" >> "$out/transfer.csv"
echo "transfer $wl sf$sf: rc=$rc wall=${wall}s bytes=$bytes files=$files"
[[ $rc -eq 0 ]] || exit $rc

# verification: same number of files and the same total size on the VM
read -r vfiles vbytes < <(ssh "$vm" "find '$dst' -type f -printf '%s\n' | awk '{n++; s+=\$1} END {print n+0, s+0}'")
if [[ "$vfiles" == "$files" && "$vbytes" == "$bytes" ]]; then
  echo "verify $wl sf$sf: OK ($vfiles files, $vbytes bytes on the VM)"
else
  echo "verify $wl sf$sf: MISMATCH host=$files files/$bytes bytes, VM=$vfiles files/$vbytes bytes" >&2
  exit 2
fi
