#!/usr/bin/env python3
"""Build the fixed Milestone 3 UC02 holdout (host side).

Same selection rule as the Milestone 2 holdout (src/prepare_uc02_scoring_holdout.py):
candidates are unmodified-PDGF Scoring-style generations with predeclared seeds
(20261110, 20261111, 20261112, ... ; -sf 1 -sp SF_TRAINING 0.5 -sp includeLabels 2.0 -sp TTVF 0.1),
iterated in seed order then original row ID; a row is selected when its WAV sha256 is
absent from *every* Training set (SF1 [Milestone 2 complete copy + M3 copy], SF3, SF10) and
not already selected.  First 100 rows win.  No model output / difficulty is used.

Reason: the Milestone 2 holdout overlaps the new SF3 (10 rows) and SF10 (29 rows) Training
audio, so it cannot be used for a fair cross-SF comparison.

Inputs   $TPCX_DATA_ROOT/data/sf{1,3,10}/uc02/training      (generate_data.py output; default
                                                            TPCX_DATA_ROOT=<repo>/experiments/datasets)
         candidate generations: --candidates-dir DIR (existing <DIR>/<seed>/ folders) or, if absent, generated
         with the unmodified PDGF into $TPCX_DATA_ROOT/holdout-candidates/<seed>/
Output   $TPCX_DATA_ROOT/holdout/uc02-holdout-m3/ (CONVERSATION_AUDIO.csv, _labels.csv, wavs, manifest.json)
         Copy it to the VM with  benchmark/transfer_data.sh holdout .
The Milestone 3 holdout additionally excluded the Milestone 2 SF1 Training copy (--extra-training sf1_m2=DIR),
reused the Milestone 2 candidate folders for seeds 20261110/20261111 (--candidates-dir) and recorded the overlap
with the Milestone 2 holdout (--m2-manifest); see experiments/datasets/holdout/uc02-holdout-m3/manifest.json.
"""
import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import unicodedata
from pathlib import Path

PROJECT = Path(unicodedata.normalize("NFC", str(Path(__file__).resolve().parents[1])))
M3 = Path(os.environ.get("TPCX_DATA_ROOT") or PROJECT / "experiments/datasets")
OUT = M3 / "holdout/uc02-holdout-m3"
GENERATED = M3 / "holdout-candidates"      # new candidate generations go here
CANDIDATES = [GENERATED]                   # searched in order; --candidates-dir entries are prepended
SEEDS = [20261110, 20261111, 20261112, 20261113, 20261114, 20261115]


def digest(p: Path):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def rows(p: Path):
    with p.open(newline="") as f:
        return list(csv.DictReader(f, delimiter="|"))


def norm(t):
    return " ".join(t.lower().split())


def training_sets(extra):
    sets = dict(extra)
    for sf in (1, 3, 10):
        sets[f"sf{sf}_m3"] = M3 / f"data/sf{sf}/uc02/training"
    out = {}
    for name, root in sets.items():
        hs, ts = set(), set()
        for r in rows(root / "CONVERSATION_AUDIO.csv"):
            p = root / r["wav_filename"]
            if p.exists():
                hs.add(digest(p))
            ts.add(norm(r["transcript"]))
        out[name] = (hs, ts)
    return out


def candidate_dir(seed):
    for base in CANDIDATES:
        d = base / str(seed)
        if (d / "CONVERSATION_AUDIO_labels.csv").exists():
            return d
    d = GENERATED / str(seed)
    d.mkdir(parents=True, exist_ok=True)
    cmd = ["docker", "--context", "colima-tpcx-pdgf", "run", "--rm", "--platform", "linux/amd64",
           "--cpus", "4", "--memory", "5g", "-v", f"{PROJECT}:/work", "-v", f"{M3}:/m3", "-w", "/work/.work/pdgf",
           "team3-pdgf-amd64:java8", "java", "-Xmx4g", "-Djava.awt.headless=true", "-jar",
           "/work/tpcx-ai-v2.0.0/lib/pdgf/pdgf.jar", "-l", "config/tpcxai-schema.xml", "-l",
           "config/tpcxai-generation.xml", "-ns", "-sf", "1", "-sp", "SF_TRAINING", "0.5", "-sp", "MY_SEED", str(seed),
           "-sp", "includeLabels", "2.0", "-sp", "TTVF", "0.1", "-s", "CONVERSATION_AUDIO",
           "-output", f'"/m3/{d.relative_to(M3)}/"']
    with (d.parent / f"generation-{seed}.log").open("w") as log:
        rc = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
    if rc:
        raise SystemExit(f"PDGF failed for seed {seed}")
    (d.parent / f"command-{seed}.json").write_text(json.dumps(cmd, indent=2))
    return d


def main():
    ap = argparse.ArgumentParser(description="Build the fixed 100-row UC02 holdout that is audio-disjoint from every "
                                             "SF1/SF3/SF10 Training set (host side).")
    ap.add_argument("--candidates-dir", action="append", default=[], type=Path,
                    help="existing candidate folder containing <seed>/ sub-folders (searched before generating)")
    ap.add_argument("--extra-training", action="append", default=[], metavar="NAME=DIR",
                    help="additional Training set whose audio must also be excluded")
    ap.add_argument("--m2-manifest", type=Path, help="Milestone 2 holdout manifest.json (overlap statistics only)")
    a = ap.parse_args()
    CANDIDATES[:0] = a.candidates_dir
    extra = {k: Path(v) for k, v in (x.split("=", 1) for x in a.extra_training)}
    if OUT.exists():
        raise SystemExit(f"Refusing to overwrite {OUT}")
    train = training_sets(extra)
    all_hashes = set().union(*[v[0] for v in train.values()])
    all_trans = set().union(*[v[1] for v in train.values()])
    (OUT / "CONVERSATION_AUDIO/wavs").mkdir(parents=True)
    selected, seen, batches = [], set(), []
    rej_train = rej_rep = 0
    for seed in SEEDS:
        d = candidate_dir(seed)
        labels = rows(d / "CONVERSATION_AUDIO_labels.csv")
        batches.append({"seed": seed, "dir": str(d), "records": len(labels)})
        for r in sorted(labels, key=lambda x: int(Path(x["wav_filename"]).stem)):
            p = d / r["wav_filename"]
            if not p.exists():
                continue
            h = digest(p)
            if h in all_hashes:
                rej_train += 1
                continue
            if h in seen:
                rej_rep += 1
                continue
            rel = f"CONVERSATION_AUDIO/wavs/{len(selected) + 1}.wav"
            shutil.copyfile(p, OUT / rel)
            selected.append({"wav_filename": rel, "transcript": r["transcript"], "source_seed": seed,
                             "source_file": r["wav_filename"], "sha256": h,
                             "transcript_in_any_training": norm(r["transcript"]) in all_trans})
            seen.add(h)
            if len(selected) == 100:
                break
        if len(selected) == 100:
            break
    if len(selected) < 100:
        raise SystemExit("not enough candidates")
    for name, cols in (("CONVERSATION_AUDIO.csv", ["wav_filename"]),
                       ("CONVERSATION_AUDIO_labels.csv", ["wav_filename", "transcript"])):
        with (OUT / name).open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=cols, delimiter="|", extrasaction="ignore", quoting=csv.QUOTE_ALL)
            w.writeheader()
            w.writerows(selected)
    manifest = {
        "type": "milestone3_fixed_independent_uc02_holdout_not_default_driver_scoring",
        "selection_rule": "first 100 unique WAV sha256 absent from all Training sets (SF1 M2, SF1/SF3/SF10 M3), "
                          "ordered by predeclared seed then original row id; no prediction-based selection",
        "rows": len(selected), "unique_hashes": len(seen),
        "overlap_with_training_audio": {k: len(seen & v[0]) for k, v in train.items()},
        "rows_whose_transcript_text_appears_in_any_training": sum(s["transcript_in_any_training"] for s in selected),
        "rejected_training_overlap": rej_train, "rejected_repeated": rej_rep, "batches": batches,
    }
    if a.m2_manifest:
        m2h = {s["sha256"] for s in json.loads(a.m2_manifest.read_text())["selected"]}
        manifest["shared_with_milestone2_holdout"] = len(seen & m2h)
        manifest["milestone2_holdout_overlap_with_training"] = {k: len(m2h & v[0]) for k, v in train.items()}
    manifest["selected"] = selected
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps({k: v for k, v in manifest.items() if k != "selected"}, indent=2))


if __name__ == "__main__":
    main()
