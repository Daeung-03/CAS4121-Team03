#!/usr/bin/env python3
"""UC02 data-integrity and quality validation for one Milestone 3 run.

Collects per split: audio count, unique audio sha256, total duration, audio bytes,
SequenceFile size, HDFS size; MFCC parquet size of the training run; epoch time/loss
from the captured YARN container logs; prediction counts and 1:1 checks; Kit WER
results (default Kit scoring vs independent holdout, kept separate); audio-hash overlap
between Training and every other split / the holdout.  Writes <run-dir>/validation.json.
"""
import argparse
import csv
import hashlib
import json
import re
import subprocess
import wave
from pathlib import Path


def hdfs_du(path):
    try:
        out = subprocess.run(["hdfs", "dfs", "-du", "-s", path], capture_output=True, text=True, timeout=120)
        return int(out.stdout.split()[0]) if out.returncode == 0 and out.stdout.strip() else None
    except Exception:
        return None


def read_rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f, delimiter="|"))


def norm(t):
    return " ".join((t or "").lower().split())


def split_stats(root: Path, csv_name="CONVERSATION_AUDIO.csv", labels_name=None):
    rows = read_rows(root / csv_name)
    hashes = {}
    dur = 0.0
    nbytes = 0
    rates = set()
    for r in rows:
        p = root / r["wav_filename"]
        b = p.read_bytes()
        nbytes += len(b)
        hashes[r["wav_filename"]] = hashlib.sha256(b).hexdigest()
        with wave.open(str(p)) as w:
            dur += w.getnframes() / w.getframerate()
            rates.add(w.getframerate())
    transcripts = None
    if "transcript" in (rows[0] if rows else {}):
        transcripts = {r["wav_filename"]: norm(r["transcript"]) for r in rows}
    elif labels_name and (root / labels_name).exists():
        transcripts = {r["wav_filename"]: norm(r["transcript"]) for r in read_rows(root / labels_name)}
    seq = root / "CONVERSATION_AUDIO.seq"
    st = {
        "rows": len(rows), "unique_ids": len({r["wav_filename"] for r in rows}),
        "unique_audio_sha256": len(set(hashes.values())),
        "duplicate_audio_rows_within_split": len(rows) - len(set(hashes.values())),
        "total_audio_seconds": round(dur, 3), "mean_audio_seconds": round(dur / len(rows), 3) if rows else None,
        "sample_rates_hz": sorted(rates), "audio_bytes": nbytes,
        "sequencefile_bytes": seq.stat().st_size if seq.exists() else None,
        "unique_normalized_transcripts": len(set(transcripts.values())) if transcripts else None,
    }
    return st, hashes, transcripts


def predictions(path: Path, ids):
    if not path.exists():
        return None
    rows = read_rows(path)
    got = [r["wav_filename"] for r in rows]
    return {"rows": len(rows), "unique_ids": len(set(got)), "missing_ids": len(set(ids) - set(got)),
            "unexpected_ids": len(set(got) - set(ids)),
            "one_to_one": len(got) == len(ids) and set(got) == set(ids) and len(set(got)) == len(got),
            "empty_transcripts": sum(1 for r in rows if not (r.get("transcript") or "").strip())}


def epoch_curve(yarn_dir: Path):
    best = []
    for f in sorted(yarn_dir.rglob("std*")):
        if f.name not in ("stdout", "stderr"):
            continue
        # Keras redraws its progress bar with backspaces / carriage returns: drop "\b" and turn "\r" into new lines
        text = f.read_text(errors="replace").replace("\b", "").replace("\r", "\n")
        # start of every epoch, e.g. "Epoch 3/25" (group 1 = epoch number, group 2 = total epochs)
        marks = list(re.finditer(r"Epoch (\d+)/(\d+)", text))
        curve = []
        for i, m in enumerate(marks):
            sec = text[m.end(): marks[i + 1].start() if i + 1 < len(marks) else None]
            # completed-epoch line of the Keras progress bar (only the final one has "- <N>s" and no ETA), e.g.
            #   "38/38 [==============================] - 155s 4s/step - loss: 79.3915 - val_loss: 68.3974"
            # groups: steps done, steps per epoch, epoch seconds, time per step, loss, val_loss (optional)
            fin = re.findall(r"(\d+)/(\d+) \[=+\] - (\d+)s ([\d.]+m?s)/step - loss: ([\d.]+)(?: - val_loss: ([\d.]+))?", sec)
            if fin:
                steps, total, secs, per, loss, vloss = fin[-1]
                curve.append({"epoch": int(m.group(1)), "steps": int(total), "epoch_seconds_keras": int(secs),
                              "time_per_step": per, "loss": float(loss),
                              "val_loss": float(vloss) if vloss else None})
        if len(curve) > len(best):
            best = curve
            src = str(f)
    return ({"source": src, "epochs": best} if best else None)


def main():
    ap = argparse.ArgumentParser(description="UC02 data-integrity and quality validation of one run directory "
                                             "(writes validation.json and audio_hashes.json).")
    ap.add_argument("--run-dir", type=Path, required=True)
    ap.add_argument("--raw", type=Path, required=True)
    ap.add_argument("--hdfs-data", required=True)
    ap.add_argument("--model-url", required=True)
    ap.add_argument("--holdout-raw", type=Path)
    a = ap.parse_args()
    res = {"workload": "uc02", "raw_dir": str(a.raw)}
    hashes, trans = {}, {}
    for split in ("training", "serving", "scoring"):
        d = a.raw / split
        if not (d / "CONVERSATION_AUDIO.csv").exists():
            continue
        st, hashes[split], trans[split] = split_stats(d, labels_name="CONVERSATION_AUDIO_labels.csv")
        st["hdfs_bytes"] = hdfs_du(f"{a.hdfs_data}/{split}")
        res[split] = st
    if a.holdout_raw and (a.holdout_raw / "CONVERSATION_AUDIO.csv").exists():
        st, hashes["holdout"], trans["holdout"] = split_stats(a.holdout_raw, labels_name="CONVERSATION_AUDIO_labels.csv")
        st["path"] = str(a.holdout_raw)
        res["holdout"] = st
    (a.run_dir / "audio_hashes.json").write_text(json.dumps(hashes, indent=1) + "\n")
    if "training" in hashes:
        th = set(hashes["training"].values())
        tt = set(trans["training"].values()) if trans.get("training") else set()
        ov = {}
        for other in ("serving", "scoring", "holdout"):
            if other in hashes:
                oh = list(hashes[other].values())
                ov[other] = {"rows": len(oh), "rows_with_audio_in_training": sum(1 for h in oh if h in th),
                             "unique_hashes_shared": len(set(oh) & th),
                             "rows_with_transcript_in_training": (sum(1 for t in trans[other].values() if t in tt)
                                                                 if trans.get(other) else None)}
        res["training_overlap"] = ov
    res["mfcc_parquet_hdfs_bytes"] = hdfs_du(f"{a.model_url}/tmp/preprocessed.parquet")
    res["model_hdfs_bytes"] = hdfs_du(f"{a.model_url}/uc02.spark.model")
    res["model_dir_hdfs_bytes"] = hdfs_du(a.model_url)
    pred = a.run_dir / "predictions"
    for split, fname in (("serving", "serving_predictions.csv"), ("scoring", "scoring_predictions.csv"),
                         ("holdout", "holdout_predictions.csv")):
        if split in hashes:
            res[f"{split}_predictions"] = predictions(pred / fname, list(hashes[split].keys()))
    for name in ("scoring", "holdout"):
        m = a.run_dir / f"{name}_metric.json"
        if m.exists():
            res[f"{name}_wer"] = json.loads(m.read_text())
    res["epoch_curve"] = epoch_curve(a.run_dir / "yarn")
    res["notes"] = ("scoring_wer = Kit default Scoring data (Driver seed rule); holdout_wer = fixed independent "
                    "holdout (audio-disjoint from Training); they are reported separately.")
    (a.run_dir / "validation.json").write_text(json.dumps(res, indent=2) + "\n")
    print(json.dumps({k: v for k, v in res.items() if k != "epoch_curve"}, indent=2))


if __name__ == "__main__":
    main()
