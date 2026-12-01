#!/usr/bin/env bash
# Rebuild the Kit Driver config copies (config/kit-spark3-*.yaml) from your own TPCx-AI Kit v2.0.0.
#
# The full config files are derived from the Kit's driver/config/default-spark3.yaml, which is distributed
# under the TPC EULA, so this repository only ships our changes as patches (config/kit-patches/*.patch).
# config/kit-patches/SHA256SUMS holds the sha256 of the files that were actually used in the experiments.
#
# usage: config/make_kit_configs.sh [KIT_DIR]        (default KIT_DIR = ./kit)
# Existing config/kit-spark3-*.yaml files are never overwritten.
set -euo pipefail
cd "$(dirname "$0")/.."
KIT=${1:-kit}
BASE="$KIT/driver/config/default-spark3.yaml"
BASE_SHA=79cfac24aa6451c8a1816ed5d38a1613bec72b306a7b290ba9cdf513cd418301   # Kit v2.0.0

sha() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -c1-64; else shasum -a 256 "$1" | cut -c1-64; fi; }

[[ -f $BASE ]] || { echo "not found: $BASE (pass the Kit directory as the first argument)"; exit 1; }
[[ $(sha "$BASE") == "$BASE_SHA" ]] || { echo "unexpected $BASE (expected TPCx-AI Kit v2.0.0, sha256 $BASE_SHA)"; exit 1; }

for p in config/kit-patches/*.patch; do
  n=$(basename "$p" .patch); out="config/$n.yaml"
  if [[ -e $out ]]; then echo "skip     $out (exists)"; continue; fi
  patch -s -o "$out" "$BASE" "$p"
  want=$(awk -v f="$n.yaml" '$2 == f {print $1}' config/kit-patches/SHA256SUMS)
  if [[ $(sha "$out") == "$want" ]]; then echo "ok       $out"; else echo "MISMATCH $out"; exit 1; fi
done
