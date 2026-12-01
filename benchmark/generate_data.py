#!/usr/bin/env python3
"""Host-side TPCx-AI data generation for Milestone 3 (runs on the macOS host).

Reproduces exactly the PDGF command lines that the Kit Driver
(driver/tpcxai-driver/data_generation.py) would build for a given scale factor,
but executes them in a Colima linux/amd64 Java 8 container (config/pdgf-amd64.Dockerfile) because
the JHDF5 native library loaded by the Kit's PDGF plugins does not support linux_aarch64.

Paths:  Kit        <repo>/tpcx-ai-v2.0.0            (mounted into the container as /work)
        PDGF work  <repo>/.work/pdgf                (copy of <kit>/data-gen with the PDGF licence accepted)
        output     $TPCX_DATA_ROOT/data/sf<N>/<workload>/<split>/      (default TPCX_DATA_ROOT=<repo>/experiments/datasets)
        records    $TPCX_DATA_ROOT/generation/sf<N>/<workload>/generation.json + per-split PDGF logs

Kit rules reproduced here:
  internal_sf = get_estimated_sf_for_size(SF)   (1 -> 0.5, 3 -> 2.125, 10 -> 12.875)
  training : -sf internal_sf -sp MY_SEED 1234 -sp includeLabels 1.0 -sp TTVF 1.0
  serving  : -sf internal_sf -sp SF_TRAINING internal_sf -sp MY_SEED 1235 -sp includeLabels 0.0 -sp TTVF 0.1
  scoring  : -sf 1 -sp SF_TRAINING internal_sf -sp MY_SEED 1234+int(internal_sf) -sp includeLabels 2.0 -sp TTVF 0.1

Timing scope (recorded per split):
  wall_seconds      = docker run start -> container exit (includes container start, JVM start,
                      PDGF init and generation).  Host clock, not VM clock.
  pdgf_overall_time = 'Overall time' printed by PDGF itself (generation only).
Existing outputs are never overwritten.
"""
import argparse
import collections
import csv
import datetime as dt
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import time
import unicodedata
from pathlib import Path

# Colima shares the NFC-normalised path; macOS may hand us the NFD spelling of a non-ASCII folder name.
PROJECT = Path(unicodedata.normalize("NFC", str(Path(__file__).resolve().parents[1])))
KIT = PROJECT / "tpcx-ai-v2.0.0"
PDGF_WORK = PROJECT / ".work/pdgf"
M3_ROOT = Path(os.environ.get("TPCX_DATA_ROOT") or PROJECT / "experiments/datasets")
IMAGE = "team3-pdgf-amd64:java8"
CONTEXT = "colima-tpcx-pdgf"
TABLES = {"uc02": ["CONVERSATION_AUDIO"], "uc10": ["financial_account", "financial_transactions"]}
EXPECTED_XML = {
    "tpcxai-schema.xml": "3f23f70acfaeb8c5df8de4325f30b42dbb3ced8a720e181e8598c1c1d64b5249",
    "tpcxai-generation.xml": "ea2dfb523d0e80e7ea1e123b7d89c7a574aa84e38e6e86d8162f5f049b4fa550",
}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def kit_internal_sf(sf: float) -> float:
    src = (KIT / "driver/tpcxai-driver/__main__.py").read_text()
    start = src.index("def get_estimated_sf_for_size")
    end = src.index("def validate_arg_is_printable")
    ns = {"math": math, "collections": collections}
    exec(src[start:end], ns)  # the Kit's own function, unmodified
    return ns["get_estimated_sf_for_size"](sf, None)


def fmt(x: float) -> str:
    return repr(float(x))


def pdgf_args(split: str, isf: float, tables, out: str):
    base = ["-l", "config/tpcxai-schema.xml", "-l", "config/tpcxai-generation.xml", "-ns"]
    if split == "training":
        p = ["-sf", fmt(isf), "-sp", "MY_SEED", "1234", "-sp", "includeLabels", "1.0", "-sp", "TTVF", "1.0"]
    elif split == "serving":
        p = ["-sf", fmt(isf), "-sp", "SF_TRAINING", fmt(isf), "-sp", "MY_SEED", "1235",
             "-sp", "includeLabels", "0.0", "-sp", "TTVF", "0.1"]
    elif split == "scoring":
        p = ["-sf", "1", "-sp", "SF_TRAINING", fmt(isf), "-sp", "MY_SEED", str(1234 + int(isf)),
             "-sp", "includeLabels", "2.0", "-sp", "TTVF", "0.1"]
    else:
        raise ValueError(split)
    return base + p + ["-s", *tables, "-output", f'"{out}/"']


def dir_stats(path: Path):
    files = [p for p in path.rglob("*") if p.is_file()]
    return {"files": len(files), "bytes": sum(p.stat().st_size for p in files)}


def main():
    ap = argparse.ArgumentParser(description="Generate the PDGF raw data of one workload and scale factor on the host.")
    ap.add_argument("--sf", type=float, required=True, help="nominal scale factor (1, 3, 10)")
    ap.add_argument("--workload", choices=["uc02", "uc10"], required=True)
    ap.add_argument("--splits", default="training,serving,scoring")
    ap.add_argument("--cpus", default="4", help="docker --cpus for the PDGF container")
    args = ap.parse_args()

    for name, digest in EXPECTED_XML.items():
        for folder in (KIT / "data-gen/config", PDGF_WORK / "config"):
            if sha256(folder / name) != digest:
                sys.exit(f"PDGF XML hash mismatch: {folder/name}")

    sf_label = f"sf{int(args.sf) if args.sf.is_integer() else args.sf}"
    isf = kit_internal_sf(args.sf)
    root = M3_ROOT / "data" / sf_label / args.workload
    meta_dir = M3_ROOT / "generation" / sf_label / args.workload
    meta_dir.mkdir(parents=True, exist_ok=True)
    gen_json = meta_dir / "generation.json"
    records = json.loads(gen_json.read_text()) if gen_json.exists() else []  # append, never drop history
    for split in args.splits.split(","):
        for attempt in range(1, 4):  # PDGF occasionally drops a WAV silently -> retry, keep failed output
            out = root / split
            if out.exists() and any(out.iterdir()):
                sys.exit(f"Refusing to overwrite existing output {out}")
            out.mkdir(parents=True, exist_ok=True)
            container_out = "/m3/" + str(out.relative_to(M3_ROOT))
            cmd = ["docker", "--context", CONTEXT, "run", "--rm", "--platform", "linux/amd64",
                   "--cpus", args.cpus, "--memory", "5g",
                   "-v", f"{PROJECT}:/work", "-v", f"{M3_ROOT}:/m3", "-w", "/work/.work/pdgf", IMAGE,
                   "java", "-Xmx4g", "-Djava.awt.headless=true", "-jar", "/work/tpcx-ai-v2.0.0/lib/pdgf/pdgf.jar",
                   *pdgf_args(split, isf, TABLES[args.workload], container_out)]
            log_path = meta_dir / f"{split}.log"
            if log_path.exists():
                log_path = meta_dir / f"{split}.attempt{sum(1 for r in records if r['split'] == split) + 1}.log"
            started = dt.datetime.now().astimezone()
            t0 = time.perf_counter()
            with log_path.open("w") as log:
                rc = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT).returncode
            wall = time.perf_counter() - t0
            ended = dt.datetime.now().astimezone()
            text = log_path.read_text(errors="replace")
            # PDGF's own total generation time at the end of its log, e.g. "Overall time\t0H0M6S197ms"
            # groups = hours, minutes, seconds, milliseconds -> converted to seconds (pdgf_overall_seconds)
            m = re.search(r"Overall time\s+(\d+)H(\d+)M(\d+)S(\d+)ms", text)
            pdgf_time = (int(m[1]) * 3600 + int(m[2]) * 60 + int(m[3]) + int(m[4]) / 1000) if m else None
            csv_hashes = {p.name: sha256(p) for p in sorted(out.glob("*.csv"))}
            integrity = {}
            meta_csv = out / "CONVERSATION_AUDIO.csv"
            if meta_csv.exists():
                with meta_csv.open(newline="") as f:
                    listed = [r["wav_filename"] for r in csv.DictReader(f, delimiter="|")]
                missing = [w for w in listed if not (out / w).is_file()]
                integrity = {"csv_rows": len(listed), "wav_files": len(list((out / "CONVERSATION_AUDIO/wavs").glob("*.wav"))),
                             "missing_wav_files": missing}
            rec = {
                "workload": args.workload, "sf": args.sf, "kit_internal_sf": isf, "split": split,
                "seed": int(cmd[cmd.index("MY_SEED") + 1]), "exit_code": rc,
                "success": rc == 0 and "Data generation finished successfully" in text
                           and not integrity.get("missing_wav_files"),
                "integrity": integrity,
                "start": started.isoformat(), "end": ended.isoformat(),
                "wall_seconds": round(wall, 3), "pdgf_overall_seconds": pdgf_time,
                "output_dir_host": str(out), **dir_stats(out), "csv_sha256": csv_hashes,
                "command": cmd, "log": str(log_path),
                "attempt": attempt,
                "timing_scope": "host docker run start->exit (container+JVM start, PDGF init, generation)",
            }
            records.append(rec)
            print(json.dumps({k: v for k, v in rec.items() if k not in ("command", "csv_sha256")}), flush=True)
            gen_json.write_text(json.dumps(records, indent=2) + "\n")
            if rec["success"]:
                break
            failed_dir = out.parent / f"{split}.failed-attempt{attempt}"
            out.rename(failed_dir)
            rec["output_dir_host"] = str(failed_dir)
            gen_json.write_text(json.dumps(records, indent=2) + "\n")
        else:
            sys.exit(f"generation failed 3 times: {split}")


if __name__ == "__main__":
    main()
