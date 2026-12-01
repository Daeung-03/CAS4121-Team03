#!/usr/bin/env python3
"""UC10 data-integrity and quality validation for one Milestone 3 run.

Memory-bounded (chunked CSV reading) so it also works for SF=10 (~70M transactions)
on the 15 GiB VM.  Writes <run-dir>/validation.json.

Join cardinality model (the Kit's UC10 joins financial_account.fa_customer_sk = senderID,
inner join):  expected_join_rows = sum over transactions of multiplicity(senderID in accounts).
"""
import argparse
import json
import subprocess
from pathlib import Path

import numpy as np
import pandas as pd

CHUNK = 4_000_000


def hdfs_du(path):
    try:
        out = subprocess.run(["hdfs", "dfs", "-du", "-s", path], capture_output=True, text=True, timeout=120)
        return int(out.stdout.split()[0]) if out.returncode == 0 and out.stdout.strip() else None
    except Exception:
        return None


def account_stats(path: Path):
    acc = pd.read_csv(path, usecols=["fa_customer_sk"], dtype={"fa_customer_sk": "int64"})
    mult = acc["fa_customer_sk"].value_counts()
    return mult, {
        "rows": int(len(acc)),
        "unique_keys": int(mult.size),
        "duplicate_key_rows": int(len(acc) - mult.size),
        "keys_with_multiplicity_gt1": int((mult > 1).sum()),
        "max_key_multiplicity": int(mult.max()),
        "bytes": path.stat().st_size,
    }


def transaction_stats(path: Path, mult: pd.Series, with_label: bool):
    cols = ["senderID", "transactionID"] + (["isFraud"] if with_label else [])
    rows = expected = unmatched = fraud = 0
    ids = []
    freq_hist = {}
    for chunk in pd.read_csv(path, usecols=cols, dtype={c: "int64" for c in cols}, chunksize=CHUNK):
        rows += len(chunk)
        m = chunk["senderID"].map(mult).fillna(0).astype("int64")
        expected += int(m.sum())
        unmatched += int((m == 0).sum())
        for k, v in m.value_counts().items():
            freq_hist[int(k)] = freq_hist.get(int(k), 0) + int(v)
        ids.append(chunk["transactionID"].to_numpy())
        if with_label:
            fraud += int(chunk["isFraud"].sum())
    ids = np.concatenate(ids) if ids else np.array([], dtype="int64")
    uniq = np.unique(ids)
    del ids
    out = {
        "rows": rows, "unique_transaction_ids": int(uniq.size), "duplicate_transaction_id_rows": int(rows - uniq.size),
        "expected_join_rows": expected, "unmatched_rows_inner_join_drops": unmatched,
        "expected_join_expansion_ratio": (expected / rows) if rows else None,
        "rows_by_sender_account_multiplicity": dict(sorted(freq_hist.items())),
        "bytes": path.stat().st_size,
    }
    if with_label:
        out["fraud_rows"] = fraud
        out["fraud_ratio"] = fraud / rows if rows else None
    return out, uniq


def prediction_stats(path: Path, input_ids: np.ndarray, expected_rows: int):
    p = pd.read_csv(path, dtype={"transactionID": "int64"})
    ids = p["transactionID"].to_numpy()
    uniq = np.unique(ids)
    label_col = [c for c in p.columns if c != "transactionID"][0]
    conflicting = int((p.groupby("transactionID")[label_col].nunique() > 1).sum())
    missing = int(input_ids.size - np.intersect1d(input_ids, uniq, assume_unique=True).size)
    unexpected = int(uniq.size - np.intersect1d(uniq, input_ids, assume_unique=True).size)
    return p, {
        "rows": int(len(p)), "unique_ids": int(uniq.size), "duplicate_id_rows": int(len(p) - uniq.size),
        "ids_with_conflicting_predictions": conflicting, "missing_input_ids": missing,
        "unexpected_ids": unexpected, "input_rows": int(input_ids.size),
        "output_input_row_ratio": len(p) / input_ids.size if input_ids.size else None,
        "expected_join_rows": expected_rows,
        "actual_equals_expected_join_cardinality": int(len(p)) == int(expected_rows),
        "one_to_one": bool(len(p) == input_ids.size and uniq.size == len(p) and missing == 0 and unexpected == 0),
        "predicted_fraud_ratio": float(pd.to_numeric(p[label_col]).mean()),
        "bytes": path.stat().st_size,
    }


def main():
    ap = argparse.ArgumentParser(description="UC10 data-integrity, join-cardinality and quality validation of one "
                                             "run directory (writes validation.json).")
    ap.add_argument("--run-dir", type=Path, required=True)
    ap.add_argument("--raw", type=Path, required=True)
    ap.add_argument("--hdfs-data", required=True)
    ap.add_argument("--model-url", required=True)
    a = ap.parse_args()
    res = {"workload": "uc10", "raw_dir": str(a.raw)}
    ids = {}
    for split in ("training", "serving", "scoring"):
        d = a.raw / split
        if not (d / "financial_account.csv").exists():
            continue
        mult, acc = account_stats(d / "financial_account.csv")
        tx, ids[split] = transaction_stats(d / "financial_transactions.csv", mult, split == "training")
        res[split] = {"financial_account": acc, "financial_transactions": tx,
                      "hdfs_bytes": hdfs_du(f"{a.hdfs_data}/{split}")}
        if split == "scoring":
            lab = pd.read_csv(d / "financial_transactions_labels.csv", dtype="int64")
            res[split]["labels"] = {"rows": int(len(lab)), "fraud_rows": int(lab["isFraud"].sum()),
                                    "fraud_ratio": float(lab["isFraud"].mean()),
                                    "unique_ids": int(lab["transactionID"].nunique())}
            res[split]["labels_file_bytes"] = (d / "financial_transactions_labels.csv").stat().st_size
    if "training" in ids:
        for other in ("serving", "scoring"):
            if other in ids:
                res[f"transaction_id_overlap_training_{other}"] = int(np.intersect1d(ids["training"], ids[other], assume_unique=True).size)
    res["hdfs_model_bytes"] = hdfs_du(a.model_url)
    pred_dir = a.run_dir / "predictions"
    if (pred_dir / "serving_predictions.csv").exists() and "serving" in ids:
        _, res["serving_predictions"] = prediction_stats(pred_dir / "serving_predictions.csv", ids["serving"],
                                                         res["serving"]["financial_transactions"]["expected_join_rows"])
    if (pred_dir / "scoring_predictions.csv").exists() and "scoring" in ids:
        p, res["scoring_predictions"] = prediction_stats(pred_dir / "scoring_predictions.csv", ids["scoring"],
                                                         res["scoring"]["financial_transactions"]["expected_join_rows"])
        lab = pd.read_csv(a.raw / "scoring/financial_transactions_labels.csv", dtype="int64")
        j = lab.merge(p, on="transactionID", how="inner")
        t, y = j["isFraud_x"].astype(int), j["isFraud_y"].astype(int)
        tp = int(((t == 1) & (y == 1)).sum()); tn = int(((t == 0) & (y == 0)).sum())
        fp = int(((t == 0) & (y == 1)).sum()); fn = int(((t == 1) & (y == 0)).sum())
        first = lab.merge(p.drop_duplicates("transactionID", keep="first"), on="transactionID", how="inner")
        res["scoring_quality"] = {
            "joined_label_prediction_rows": int(len(j)),
            "accuracy_recomputed_on_joined_rows": float((t == y).mean()),
            "accuracy_first_prediction_per_id_diagnostic_only": float((first["isFraud_x"] == first["isFraud_y"]).mean()),
            "confusion_matrix_tn_fp_fn_tp": [tn, fp, fn, tp],
            "precision_fraud": tp / (tp + fp) if tp + fp else 0.0,
            "recall_fraud": tp / (tp + fn) if tp + fn else 0.0,
        }
        m = a.run_dir / "scoring_metric.json"
        if m.exists():
            res["scoring_quality"]["kit_metric"] = json.loads(m.read_text())
    res["interpretation_note"] = ("Kit accuracy is computed by the Kit scoring() inner merge of labels and predictions on "
                                  "transactionID; duplicated prediction rows (from duplicate account keys) are counted "
                                  "multiple times, so the Kit accuracy is not a 1:1 per-transaction accuracy.")
    (a.run_dir / "validation.json").write_text(json.dumps(res, indent=2) + "\n")
    print(json.dumps({k: v for k, v in res.items() if k.endswith("predictions") or k == "scoring_quality"}, indent=2))


if __name__ == "__main__":
    main()
