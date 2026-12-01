#!/usr/bin/env python3
"""UC02 raw dataset profile for every generated SF + the fixed holdout (no Spark, no training).

Uses validate_uc02.split_stats() (same code as the per-run validation) on the host copies of the PDGF output
($TPCX_DATA_ROOT/data/sf<N>/uc02/<split> and $TPCX_DATA_ROOT/holdout/uc02-holdout-m3; default
TPCX_DATA_ROOT=<repo>/experiments/datasets). Reports per SF and split: rows, unique audio (sha256),
within-split duplicates, total audio seconds, bytes, and cross-split / cross-SF overlap (audio hash and
normalised transcript) = data-contamination evidence. Writes experiments/datasets/uc02_dataset_profile.json.
"""
import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "benchmark"))
from validate_uc02 import split_stats  # noqa: E402

SFS = (1, 3, 10)


def main():
    ap = argparse.ArgumentParser(description="Profile the generated UC02 datasets and the holdout (needs the raw WAV data).")
    ap.add_argument("--data-root", type=Path,
                    default=Path(os.environ.get("TPCX_DATA_ROOT") or ROOT / "experiments/datasets"))
    ap.add_argument("--holdout", type=Path, help="holdout directory (default: <data-root>/holdout/uc02-holdout-m3)")
    ap.add_argument("--out", type=Path, default=ROOT / "experiments/datasets/uc02_dataset_profile.json")
    ap.add_argument("--overwrite", action="store_true", help="replace an existing output file")
    args = ap.parse_args()
    if args.out.exists() and not args.overwrite:
        raise SystemExit(f"{args.out} exists (measured profile); use --out or --overwrite")
    DATA = args.data_root / "data"
    HOLD = args.holdout or args.data_root / "holdout/uc02-holdout-m3"
    res = {"scope": "PDGF UC02 output as loaded by the Kit (CSV rows + WAV files); seconds = WAV frames / sample rate; "
                    "overlap counts rows of the other split whose audio sha256 (or normalised transcript) occurs in the "
                    "training split of the given SF",
           "splits": {}, "overlap_with_training": {}, "cross_sf_training": {}}
    H, T = {}, {}
    for sf in SFS:
        for split in ("training", "serving", "scoring"):
            d = DATA / f"sf{sf}/uc02/{split}"
            if not (d / "CONVERSATION_AUDIO.csv").exists():
                continue
            st, h, t = split_stats(d, labels_name="CONVERSATION_AUDIO_labels.csv")
            res["splits"][f"sf{sf}/{split}"] = st
            H[(sf, split)], T[(sf, split)] = h, t
    st, h, t = split_stats(HOLD, labels_name="CONVERSATION_AUDIO_labels.csv")
    res["splits"]["holdout"] = st
    H[("h", "holdout")], T[("h", "holdout")] = h, t

    for sf in SFS:
        th = set(H[(sf, "training")].values())
        tt = set(T[(sf, "training")].values()) if T.get((sf, "training")) else set()
        ov = {}
        for key in [(sf, "serving"), (sf, "scoring"), ("h", "holdout")]:
            if key not in H:
                continue
            oh = list(H[key].values())
            ot = T.get(key)
            ov[key[1]] = {"rows": len(oh), "rows_with_audio_in_training": sum(1 for x in oh if x in th),
                          "unique_hashes_shared": len(set(oh) & th),
                          "rows_with_transcript_in_training": (sum(1 for x in ot.values() if x in tt) if ot else None)}
        res["overlap_with_training"][f"sf{sf}"] = ov
        base = res["splits"][f"sf{sf}/training"]
        res["splits"][f"sf{sf}/training"]["growth_vs_sf1"] = {
            k: base[k] / res["splits"]["sf1/training"][k]
            for k in ("rows", "unique_audio_sha256", "total_audio_seconds", "audio_bytes")}

    for a in SFS:
        for b in SFS:
            if a < b:
                A, B = set(H[(a, "training")].values()), set(H[(b, "training")].values())
                fa = [r for r in H[(a, "training")]]
                same_name_same_audio = sum(1 for k in fa if H[(b, "training")].get(k) == H[(a, "training")][k])
                res["cross_sf_training"][f"sf{a}_vs_sf{b}"] = {
                    "unique_hashes_a": len(A), "unique_hashes_b": len(B), "shared_unique_hashes": len(A & B),
                    "a_subset_of_b": A <= B, "rows_a_with_identical_file_in_b_same_name": same_name_same_audio,
                    "rows_a": len(fa)}

    args.out.write_text(json.dumps(res, indent=2) + "\n")
    for k, v in res["splits"].items():
        print(k, v["rows"], v["unique_audio_sha256"], v["total_audio_seconds"], v["audio_bytes"])
    print(json.dumps(res["overlap_with_training"], indent=1))
    print(json.dumps(res["cross_sf_training"], indent=1))


if __name__ == "__main__":
    main()
