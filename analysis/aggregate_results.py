#!/usr/bin/env python3
"""Aggregate the final Milestone 3 runs into the summary CSV files used by the report.

Only the runs listed in MAIN_RUNS and RESOURCE_RUNS are read, so failed attempts, Milestone 2 runs and the
supplementary dynamic-padding experiment can never mix into the main results.

Reads   experiments/runs/<uc>/sf<N>/<run-id>/{metadata.json, timing.csv, validation.json, spark_metrics.json,
                                          scoring_metric.json, holdout_metric.json}
        experiments/datasets/generation/sf<N>/<uc>/generation.json   (host PDGF timings)
        experiments/datasets/transfer/transfer.csv                    (host -> VM rsync timings)
Writes  experiments/results/
          performance_metrics.csv   one row per workload and SF: stage times, input sizes, throughput, ratios to SF1
          quality_summary.csv       Kit Scoring / holdout metric, prediction cardinality, data overlap
          dataset_statistics.csv    input size per workload, SF and split
          uc10_resource_test.csv    UC10 SF3 executor cores 1/2/4: times, speedup, parallel efficiency
          timing_summary.csv        every timed (sub)stage of the selected runs + host generation / transfer
          spark_summary.csv         per Spark application (event-log metrics)
Times: Kit Driver SubPhase.WORK for load/training/serving, subprocess wall time for scoring_load/scoring/holdout.
Only measured values are written; a missing measurement stays empty (never interpolated).
"""
import argparse
import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
EXP = ROOT / "experiments"
RUNS = EXP / "runs"
DATASETS = EXP / "datasets"
OUT = EXP / "results"

# final runs of the report (one run per condition)
MAIN_RUNS = {("uc02", 1): "kit-001", ("uc02", 3): "kit-003", ("uc02", 10): "kit-001",
             ("uc10", 1): "run-001", ("uc10", 3): "run-001", ("uc10", 10): "run-001"}
# supplementary UC10 resource test at SF3: executor cores -> run id (2 cores = the data-scalability run)
RESOURCE_RUNS = {1: "res-c1-001", 2: "run-001", 4: "res-c4-001"}

STAGES = [("load", "kit_driver_LOADING"), ("scoring_load", "create+load_hdfs"), ("training", "kit_driver_TRAINING"),
          ("serving", "kit_driver_SERVING"), ("scoring", "inference"), ("holdout", "inference")]
# stages that make up the "measured VM-side stage runtime" (holdout is an extra evaluation, not included)
SHARE_STAGES = ["load", "scoring_load", "training", "serving", "scoring"]


def jload(p):
    try:
        return json.loads(Path(p).read_text())
    except (OSError, ValueError):
        return None


def run_dir(uc, sf, rid):
    d = RUNS / uc / f"sf{sf}" / rid
    if not (d / "timing.csv").exists():
        raise SystemExit(f"missing run directory or timing.csv: {d}")
    return d


def stage_time(t, stage, substage):
    """Kit WORK time when recorded (Driver phases), otherwise the subprocess wall time; last successful row."""
    r = t[(t.stage == stage) & (t.substage == substage) & (t.status == "success")]
    if not len(r):
        return None
    x = r.iloc[-1]
    return float(x.kit_work_s) if not pd.isna(x.kit_work_s) else float(x.wall_s)


def performance_row(uc, sf, rid, d, t, meta, v):
    p = {"workload": uc, "sf": sf, "run_id": rid, "tag": meta.get("tag", ""),
         "executor_cores_override": meta.get("executor_cores_override")}
    for st in STAGES:
        p[f"{st[0]}_s"] = stage_time(t, *st)
    parts = [p[f"{s}_s"] for s in SHARE_STAGES if p.get(f"{s}_s") is not None]
    if p.get("training_s") and parts:
        p["training_share_of_vm_stage_time_pct"] = 100 * p["training_s"] / sum(parts)
    if uc == "uc10":
        for split in ("training", "serving", "scoring"):
            n = (v.get(split) or {}).get("financial_transactions", {}).get("rows")
            p[f"{split}_input_transactions"] = n
            if n and p.get(f"{split}_s"):
                p[f"{split}_throughput_tx_per_s"] = n / p[f"{split}_s"]
    else:
        for split in ("training", "serving", "scoring", "holdout"):
            s = v.get(split) or {}
            if s:
                p[f"{split}_files"] = s["rows"]
                p[f"{split}_audio_seconds"] = s["total_audio_seconds"]
                if p.get(f"{split}_s"):
                    p[f"{split}_throughput_files_per_s"] = s["rows"] / p[f"{split}_s"]
    return p


def quality_row(uc, sf, rid, meta, v, d):
    q = {"workload": uc, "sf": sf, "run_id": rid, "tag": meta.get("tag", "")}
    for name in ("scoring", "holdout"):
        m = jload(d / f"{name}_metric.json")
        if m:
            q[f"{name}_metric"] = m["metric"]
            q[f"{name}_value"] = m["value"]
            q[f"{name}_threshold"] = m["threshold"]
            q[f"{name}_threshold_met"] = m["threshold_met"]
    if uc == "uc10":
        for split in ("serving", "scoring"):
            p = v.get(f"{split}_predictions") or {}
            for k in ("input_rows", "rows", "unique_ids", "duplicate_id_rows", "ids_with_conflicting_predictions",
                      "output_input_row_ratio", "expected_join_rows", "actual_equals_expected_join_cardinality",
                      "one_to_one", "predicted_fraud_ratio"):
                q[f"{split}_pred_{k}"] = p.get(k)
        sq = v.get("scoring_quality") or {}
        q["scoring_accuracy_first_pred_per_id"] = sq.get("accuracy_first_prediction_per_id_diagnostic_only")
        q["scoring_precision_fraud"] = sq.get("precision_fraud")
        q["scoring_recall_fraud"] = sq.get("recall_fraud")
        q["scoring_confusion_tn_fp_fn_tp"] = json.dumps(sq.get("confusion_matrix_tn_fp_fn_tp"))
        q["training_fraud_ratio"] = (v.get("training") or {}).get("financial_transactions", {}).get("fraud_ratio")
        q["scoring_label_fraud_ratio"] = (v.get("scoring") or {}).get("labels", {}).get("fraud_ratio")
        q["txid_overlap_training_scoring"] = v.get("transaction_id_overlap_training_scoring")
        q["txid_overlap_training_serving"] = v.get("transaction_id_overlap_training_serving")
    else:
        ov = v.get("training_overlap") or {}
        for split in ("serving", "scoring", "holdout"):
            o = ov.get(split) or {}
            q[f"{split}_rows"] = o.get("rows")
            q[f"{split}_rows_audio_in_training"] = o.get("rows_with_audio_in_training")
            q[f"{split}_rows_transcript_in_training"] = o.get("rows_with_transcript_in_training")
            p = v.get(f"{split}_predictions") or {}
            q[f"{split}_pred_rows"] = p.get("rows")
            q[f"{split}_pred_one_to_one"] = p.get("one_to_one")
        ep = (v.get("epoch_curve") or {}).get("epochs") or []
        q["epochs_completed"] = len(ep)
        if ep:
            q["final_training_loss"] = ep[-1]["loss"]
            q["final_validation_loss"] = ep[-1]["val_loss"]
        q["model_hdfs_bytes"] = v.get("model_hdfs_bytes")
    return q


def dataset_rows(uc, sf, v):
    rows = []
    for split in ("training", "serving", "scoring", "holdout"):
        s = v.get(split)
        if not s:
            continue
        if uc == "uc10":
            tx, acc = s["financial_transactions"], s["financial_account"]
            rows.append({"workload": uc, "sf": sf, "split": split, "transactions": tx["rows"],
                         "accounts": acc["rows"], "account_unique_keys": acc["unique_keys"],
                         "account_duplicate_key_rows": acc["duplicate_key_rows"],
                         "keys_with_multiplicity_gt1": acc["keys_with_multiplicity_gt1"],
                         "expected_join_rows": tx["expected_join_rows"],
                         "expected_join_expansion_ratio": tx["expected_join_expansion_ratio"],
                         "unmatched_transactions": tx["unmatched_rows_inner_join_drops"],
                         "fraud_ratio": tx.get("fraud_ratio", (s.get("labels") or {}).get("fraud_ratio")),
                         "raw_bytes": tx["bytes"] + acc["bytes"] + s.get("labels_file_bytes", 0),
                         "hdfs_bytes": s.get("hdfs_bytes")})
        else:
            rows.append({"workload": uc, "sf": sf, "split": split, "audio_files": s["rows"],
                         "unique_audio_sha256": s["unique_audio_sha256"],
                         "duplicate_audio_rows_within_split": s["duplicate_audio_rows_within_split"],
                         "total_audio_seconds": s["total_audio_seconds"], "audio_bytes": s["audio_bytes"],
                         "sequencefile_bytes": s["sequencefile_bytes"], "hdfs_bytes": s.get("hdfs_bytes"),
                         "unique_normalized_transcripts": s.get("unique_normalized_transcripts")})
    return rows


def spark_rows(uc, sf, rid, meta, d):
    rows = []
    for app in jload(d / "spark_metrics.json") or []:
        tm = app.get("task_metrics_total") or {}
        td = app.get("task_duration_s") or {}
        rows.append({"workload": uc, "sf": sf, "run_id": rid, "tag": meta.get("tag", ""),
                     "benchmark_stage": app.get("benchmark_stage"), "app_id": app.get("app_id"),
                     "app_name": app.get("name"), "app_duration_s": app.get("duration_s"),
                     "num_executors": app.get("num_executors"), "executor_total_cores": app.get("executor_total_cores"),
                     "num_jobs": app.get("num_jobs"), "num_tasks": app.get("tasks"), "failed_tasks": app.get("failed_tasks"),
                     "task_duration_mean_s": td.get("mean"), "task_duration_p95_s": td.get("p95"),
                     "task_duration_max_s": td.get("max"), **tm})
    return rows


def host_rows():
    """Host-side PDGF generation and host -> VM transfer timings (data preparation, not workload stages)."""
    rows = []
    for g in sorted((DATASETS / "generation").glob("sf*/*/generation.json")):
        for r in jload(g) or []:
            rows.append({"run_id": "data", "workload": r["workload"], "sf": int(r["sf"]),
                         "stage": "data_generation", "substage": r["split"], "start_iso": r["start"], "end_iso": r["end"],
                         "wall_s": r["wall_seconds"], "kit_work_s": r["pdgf_overall_seconds"], "exit_code": r["exit_code"],
                         "status": "success" if r["success"] else "failed",
                         "scope": "host: docker run start->exit (kit_work_s column = PDGF 'Overall time')",
                         "note": f"seed={r['seed']} files={r['files']} bytes={r['bytes']}"})
    tr = DATASETS / "transfer/transfer.csv"
    if tr.exists():
        for _, r in pd.read_csv(tr).iterrows():
            rows.append({"run_id": "data", "workload": r.workload, "sf": r.sf, "stage": "host_to_vm_transfer",
                         "substage": "rsync", "start_iso": r.start_iso, "end_iso": r.end_iso, "wall_s": r.wall_s,
                         "exit_code": r.exit_code, "status": "success" if r.exit_code == 0 else "failed",
                         "scope": "host: rsync -a over ssh start->exit", "note": f"bytes={r.bytes} files={r.files}"})
    return rows


def main():
    argparse.ArgumentParser(description="Aggregate the final runs in experiments/runs/ into experiments/results/*.csv "
                                        "(run IDs: MAIN_RUNS / RESOURCE_RUNS in this file).").parse_args()
    perf, quality, datasets, timing, spark = [], [], [], [], []
    selected = [(uc, sf, rid) for (uc, sf), rid in MAIN_RUNS.items()]
    selected += [("uc10", 3, rid) for rid in RESOURCE_RUNS.values() if ("uc10", 3, rid) not in selected]
    for uc, sf, rid in selected:
        d = run_dir(uc, sf, rid)
        meta = jload(d / "metadata.json") or {}
        v = jload(d / "validation.json") or {}
        t = pd.read_csv(d / "timing.csv")
        timing.append(t)
        spark += spark_rows(uc, sf, rid, meta, d)
        if MAIN_RUNS.get((uc, sf)) == rid:
            perf.append(performance_row(uc, sf, rid, d, t, meta, v))
            quality.append(quality_row(uc, sf, rid, meta, v, d))
            datasets += dataset_rows(uc, sf, v)

    pf = pd.DataFrame(perf).sort_values(["workload", "sf"]).reset_index(drop=True)
    for col in ("load_s", "training_s", "serving_s", "scoring_s", "training_input_transactions", "training_files"):
        if col in pf:
            base = pf[pf.sf == 1].set_index("workload")[col]
            pf[f"{col}_vs_sf1"] = [r[col] / base[r.workload] if pd.notna(r[col]) and pd.notna(base.get(r.workload))
                                   else None for _, r in pf.iterrows()]
    for size, unit in (("training_input_transactions", "tx"), ("training_files", "file")):
        if size in pf:  # Training time per input unit relative to SF1 (report Section 3.2)
            pf[f"training_s_per_{unit}_vs_sf1"] = pf["training_s_vs_sf1"] / pf[f"{size}_vs_sf1"]

    res = []
    for cores, rid in sorted(RESOURCE_RUNS.items()):
        t = pd.read_csv(run_dir("uc10", 3, rid) / "timing.csv")
        res.append({"executor_cores": cores, "run_id": rid, "training_s": stage_time(t, "training", "kit_driver_TRAINING"),
                    "serving_s": stage_time(t, "serving", "kit_driver_SERVING")})
    rt = pd.DataFrame(res)
    t1 = rt.set_index("executor_cores").loc[1]
    for col in ("training", "serving"):
        rt[f"{col}_speedup"] = t1[f"{col}_s"] / rt[f"{col}_s"]
        rt[f"{col}_parallel_efficiency_pct"] = 100 * rt[f"{col}_speedup"] / rt.executor_cores

    ts = pd.concat(timing + [pd.DataFrame(host_rows())], ignore_index=True)
    out = {"performance_metrics": pf, "quality_summary": pd.DataFrame(quality),
           "dataset_statistics": pd.DataFrame(datasets), "uc10_resource_test": rt,
           "timing_summary": ts, "spark_summary": pd.DataFrame(spark)}
    OUT.mkdir(parents=True, exist_ok=True)
    for name, df in out.items():
        df.to_csv(OUT / f"{name}.csv", index=False)
        print(f"{name}: {len(df)} rows")


if __name__ == "__main__":
    main()
