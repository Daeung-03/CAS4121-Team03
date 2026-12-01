#!/usr/bin/env python3
"""Draw the Milestone 3 report figures from experiments/results/*.csv (run aggregate_results.py first).

Output: experiments/figures/
  uc02_execution_time.png      UC02 stage times by SF                          (report Figure 3)
  uc10_execution_time.png      UC10 stage times by SF                          (report Figure 4)
  stage_breakdown.png          share of each stage in the VM-side stage time   (report Figure 5)
  scaling_vs_linear.png        Training time growth vs input growth           (report Figure 6)
  uc10_resource_scaling.png    UC10 SF3 speedup / parallel efficiency         (report Figure 8)
  uc02_wer.png                 UC02 Scoring WER and holdout WER               (report Figure 7)
  uc10_accuracy.png            UC10 Scoring accuracy
  uc10_join_cardinality.png    UC10 join row growth caused by duplicate account keys (data integrity)
  uc02_data_contamination.png  UC02 Serving / Scoring / holdout audio overlap with Training (data integrity)
Every figure uses measured rows only (one run per SF); a missing value is not drawn.
"""
import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RES = ROOT / "experiments/results"
FIG = ROOT / "experiments/figures"
SF_COLOR = {1: "#257de0", 3: "#f47230", 10: "#00b894"}
STAGE_COLOR = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
TEXT2 = "#666666"
SCOPE = "Scope: Kit Driver SubPhase.WORK for LOADING/TRAINING/SERVING; scoring/holdout = spark-submit wall time."
plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.edgecolor": "#bbbbbb", "axes.grid": True, "grid.color": "#e6e6e6",
                     "grid.linewidth": 0.6, "axes.axisbelow": True, "axes.titlesize": 10})


def load(name):
    p = RES / f"{name}.csv"
    return pd.read_csv(p) if p.exists() else pd.DataFrame()


def foot(fig, text):
    fig.text(0.01, 0.005, text, fontsize=7, color=TEXT2, ha="left", va="bottom", wrap=True)


def save(fig, name):
    fig.savefig(FIG / name, dpi=150)
    plt.close(fig)


def stage_panels(perf, uc, stages, title, fname, note=""):
    p = perf[perf.workload == uc]
    if p.empty:
        return
    fig, axes = plt.subplots(1, len(stages), figsize=(3.1 * len(stages), 3.2))
    for ax, (col, label) in zip(np.atleast_1d(axes), stages):
        sfs = sorted(p.sf.unique())
        for i, sf in enumerate(sfs):
            v = p[p.sf == sf][col].dropna()
            if v.empty:
                continue
            v = float(v.iloc[0])
            ax.bar(i, v, width=0.6, color=SF_COLOR.get(sf, "#999"), edgecolor="white", linewidth=2)
            ax.annotate(f"{v:.0f}" if v >= 10 else f"{v:.1f}", (i, v), xytext=(0, 3), textcoords="offset points",
                        ha="center", fontsize=8)
        ax.set_xticks(range(len(sfs)), [f"SF{s}" for s in sfs])
        ax.set_title(label)
        ax.set_ylabel("seconds (s)")
    fig.suptitle(title, fontsize=11)
    foot(fig, SCOPE + note + " One run per SF.")
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    save(fig, fname)


def breakdown(perf):
    stages = [("load_s", "HDFS load (train+serve)"), ("scoring_load_s", "HDFS load (scoring)"),
              ("training_s", "Training"), ("serving_s", "Serving"), ("scoring_s", "Scoring inference")]
    rows = [(f"{r.workload.upper()} SF{r.sf}", [r.get(c, np.nan) for c, _ in stages])
            for _, r in perf.sort_values(["workload", "sf"]).iterrows()]
    fig, ax = plt.subplots(figsize=(8, 0.5 * len(rows) + 1.6))
    for y, (label, vals) in enumerate(rows):
        vals = [np.nan if v is None else float(v) for v in vals]
        tot = np.nansum(vals)
        left = 0
        for k, v in enumerate(vals):
            if np.isnan(v):
                continue
            share = v / tot * 100
            ax.barh(y, share, left=left, color=STAGE_COLOR[k], edgecolor="white", linewidth=2, height=0.6)
            if share > 7:
                ax.text(left + share / 2, y, f"{share:.0f}%", ha="center", va="center", fontsize=7, color="white")
            left += share
        ax.text(101, y, f"{tot:,.0f} s", va="center", fontsize=8)
    ax.set_yticks(range(len(rows)), [r[0] for r in rows])
    ax.set_xlim(0, 115)
    ax.set_xlabel("share of measured VM-side stage time (%)")
    ax.invert_yaxis()
    ax.legend([plt.Rectangle((0, 0), 1, 1, color=STAGE_COLOR[k]) for k in range(len(stages))],
              [s[1] for s in stages], ncol=3, fontsize=7, loc="upper center", bbox_to_anchor=(0.5, -0.25), frameon=False)
    ax.set_title("Stage breakdown per workload and scale factor")
    foot(fig, "Excludes host-side PDGF generation, host->VM transfer and the UC02 holdout evaluation. " + SCOPE)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    save(fig, "stage_breakdown.png")


def scaling(perf):
    panels = [(uc, col) for uc, col in (("uc02", "training_files"), ("uc10", "training_input_transactions"))
              if col in perf and not perf[(perf.workload == uc) & (perf.sf == 1)].empty]
    if not panels:
        return
    fig, axes = plt.subplots(1, len(panels), figsize=(4.8 * len(panels), 3.8), squeeze=False)
    for ax, (uc, size_col) in zip(axes[0], panels):
        m = perf[perf.workload == uc].set_index("sf").sort_index()
        base = m.loc[1]
        xs_all = []
        for k, (col, label) in enumerate((("training_s", "Training"), ("serving_s", "Serving"), ("load_s", "HDFS load"))):
            x = m[size_col] / base[size_col]
            y = m[col] / base[col]
            ok = x.notna() & y.notna()
            ax.plot(x[ok], y[ok], marker="o", ms=6, lw=2, color=STAGE_COLOR[k], label=label)
            for sf in m.index[ok]:
                ax.annotate(f"SF{sf}", (x[sf], y[sf]), xytext=(4, -10), textcoords="offset points", fontsize=7, color=TEXT2)
            xs_all += list(x[ok])
        lim = max(xs_all) * 1.1
        ax.plot([0, lim], [0, lim], ls="--", color="#999", lw=1, label="ideal linear (time ∝ data)")
        ax.set_xlabel(f"training data size relative to SF1 ({'transactions' if uc == 'uc10' else 'audio files'})")
        ax.set_ylabel("execution time relative to SF1")
        ax.set_title(f"{uc.upper()}: time growth vs data growth")
        ax.legend(fontsize=7, frameon=False)
    foot(fig, "Ratios = time per SF / SF1 (Kit WORK, one run per SF); x = measured Training input size. "
              "Serving/load are plotted against the Training size ratio for a common axis.")
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    save(fig, "scaling_vs_linear.png")


def uc02_wer(q):
    u2 = q[q.workload == "uc02"].set_index("sf").sort_index()
    if u2.empty:
        return
    sfs = list(u2.index)
    fig, ax = plt.subplots(figsize=(5.2, 3.4))
    for k, (col, label) in enumerate((("scoring_value", "Kit Scoring data"), ("holdout_value", "independent holdout (100)"))):
        ok = u2[col].dropna()
        ax.plot([sfs.index(s) for s in ok.index], ok.values, marker="o", ms=7, lw=2, color=STAGE_COLOR[k], label=label)
        for s, v in ok.items():
            ax.annotate(f"{v:.3f}", (sfs.index(s), v), xytext=(5, 4), textcoords="offset points", fontsize=7)
    ax.axhline(0.5, color="#999", ls="--", lw=1)
    ax.text(len(sfs) - 1, 0.51, "threshold WER ≤ 0.5", fontsize=7, color=TEXT2, ha="right")
    ax.set_xticks(range(len(sfs)), [f"SF{s}" for s in sfs])
    ax.set_ylabel("word error rate (lower is better)")
    ax.set_title("UC02 WER by training scale factor")
    ax.legend(fontsize=7, frameon=False)
    ov = "; ".join(f"SF{s} {int(r.scoring_rows_audio_in_training)}/{int(r.scoring_rows)}" for s, r in u2.iterrows()
                   if pd.notna(r.get("scoring_rows_audio_in_training")))
    foot(fig, f"Kit scoring() WER, one run per SF. Scoring rows whose audio is in Training: {ov}. "
              "The holdout shares no audio or transcript with any Training set.")
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    save(fig, "uc02_wer.png")


def uc10_accuracy(q):
    u10 = q[q.workload == "uc10"].set_index("sf").sort_index()
    if u10.empty:
        return
    sfs = list(u10.index)
    fig, ax = plt.subplots(figsize=(5.2, 3.4))
    for i, sf in enumerate(sfs):
        v = u10.loc[sf, "scoring_value"]
        f = u10.loc[sf, "scoring_accuracy_first_pred_per_id"]
        ax.scatter([i], [v], color=SF_COLOR[sf], s=30, zorder=3)
        ax.scatter([i], [f], marker="x", color="#333", s=25, zorder=3)
        ax.annotate(f"{v:.5f}", (i, v), xytext=(8, 0), textcoords="offset points", fontsize=7)
    ax.axhline(0.7, color="#999", ls="--", lw=1)
    ax.text(len(sfs) - 1, 0.705, "threshold accuracy ≥ 0.7", fontsize=7, color=TEXT2, ha="right")
    ax.set_xticks(range(len(sfs)), [f"SF{s}" for s in sfs])
    ax.set_ylabel("accuracy")
    ax.set_title("UC10 Scoring accuracy by scale factor")
    ax.legend(["Kit scoring() accuracy", "first prediction per ID (diagnostic)"], fontsize=7, frameon=False, loc="center right")
    foot(fig, "Kit scoring() inner-merges labels with predictions on transactionID; duplicated prediction rows are counted multiple times.")
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, "uc10_accuracy.png")


def uc10_join(ds, q):
    d = ds[ds.workload == "uc10"]
    if d.empty:
        return
    u10 = q[q.workload == "uc10"].set_index("sf")
    splits = ["training", "serving", "scoring"]
    sfs = sorted(d.sf.unique())
    w = 0.8 / len(sfs)
    fig, ax = plt.subplots(figsize=(5.6, 3.4))
    for i, sf in enumerate(sfs):
        vals = [(d[(d.sf == sf) & (d.split == s)].expected_join_expansion_ratio.iloc[0] - 1) * 100 for s in splits]
        ax.bar(np.arange(3) + i * w - 0.4 + w / 2, vals, width=w, color=SF_COLOR[sf], edgecolor="white", linewidth=2,
               label=f"SF{sf}")
        for k, s in ((1, "serving"), (2, "scoring")):
            v = u10.loc[sf, f"{s}_pred_output_input_row_ratio"] if sf in u10.index else np.nan
            if pd.notna(v):
                ax.scatter(k + i * w - 0.4 + w / 2, (v - 1) * 100, marker="D", color="#333", s=14, zorder=3)
    ax.set_xticks(range(3), splits)
    ax.set_ylabel("join row growth over input (%)")
    ax.set_title("UC10 join cardinality growth (duplicate account keys)")
    ax.legend(fontsize=7, frameon=False)
    foot(fig, "Bars = expected growth from key multiplicities (Σ mult(senderID) / transactions - 1). "
              "Diamonds = measured prediction rows / input rows - 1.")
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    save(fig, "uc10_join_cardinality.png")


def uc02_contamination(q):
    u2 = q[q.workload == "uc02"].set_index("sf").sort_index()
    if u2.empty:
        return
    splits = [("serving", "Serving"), ("scoring", "Scoring"), ("holdout", "independent holdout")]
    sfs = list(u2.index)
    w = 0.8 / len(sfs)
    fig, ax = plt.subplots(figsize=(6.4, 3.4))
    for i, sf in enumerate(sfs):
        vals = [100 * u2.loc[sf, f"{s}_rows_audio_in_training"] / u2.loc[sf, f"{s}_rows"] for s, _ in splits]
        xs = np.arange(len(splits)) + i * w - 0.4 + w / 2
        ax.bar(xs, vals, w, color=SF_COLOR[sf], edgecolor="white", linewidth=2, label=f"SF{sf}")
        for xx, v in zip(xs, vals):
            ax.text(xx, v + 1.5, f"{v:.0f}", ha="center", fontsize=7)
    ax.set_xticks(range(len(splits)), [s[1] for s in splits])
    ax.set_ylabel("rows whose audio is in Training (%)")
    ax.set_ylim(0, 112)
    ax.set_title("UC02 audio overlap with the same SF's Training set")
    ax.legend(fontsize=7, frameon=False)
    foot(fig, "Exact sha256 match of the WAV file (validate_uc02.py). The holdout is selected to be disjoint from every "
              "Training set (prepare_holdout.py).")
    fig.tight_layout(rect=(0, 0.07, 1, 1))
    save(fig, "uc02_data_contamination.png")


def resource_test(rt):
    if rt.empty:
        return
    m = rt.set_index("executor_cores").sort_index()
    fig, axes = plt.subplots(1, 2, figsize=(8, 3.3))
    for k, col in enumerate(("training", "serving")):
        axes[0].plot(m.index, m[f"{col}_speedup"], marker="o", lw=2, color=STAGE_COLOR[k], label=col)
        axes[1].plot(m.index, m[f"{col}_parallel_efficiency_pct"], marker="o", lw=2, color=STAGE_COLOR[k], label=col)
        for c, v in m[f"{col}_speedup"].items():
            axes[0].annotate(f"{v:.2f}×", (c, v), xytext=(4, 6 if col == "training" else -12), textcoords="offset points",
                             fontsize=7, color=STAGE_COLOR[k])
    axes[0].plot(m.index, m.index, ls="--", color="#999", lw=1, label="ideal")
    axes[0].set_xlabel("executor cores"); axes[0].set_ylabel("speedup S(p) = T(1) / T(p)"); axes[0].legend(fontsize=7, frameon=False)
    axes[1].set_xlabel("executor cores"); axes[1].set_ylabel("parallel efficiency E(p) = S(p) / p (%)"); axes[1].set_ylim(0, 110)
    axes[0].set_title("UC10 SF3 speedup"); axes[1].set_title("UC10 SF3 parallel efficiency")
    for ax in axes:
        ax.set_xticks(list(m.index))
    foot(fig, "Single VM (5 vCPU); 1 executor with p cores; Kit WORK time; 2 cores = the SF3 data-scalability run. Not a multi-node scale-out.")
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, "uc10_resource_scaling.png")


def main():
    argparse.ArgumentParser(description="Draw the report figures from experiments/results/*.csv "
                                        "into experiments/figures/ (run analysis/aggregate_results.py first).").parse_args()
    FIG.mkdir(parents=True, exist_ok=True)
    perf, q, ds, rt = load("performance_metrics"), load("quality_summary"), load("dataset_statistics"), load("uc10_resource_test")
    if perf.empty:
        raise SystemExit(f"{RES}/performance_metrics.csv not found: run analysis/aggregate_results.py first")
    stage_panels(perf, "uc02", [("training_s", "Training"), ("serving_s", "Serving"), ("scoring_s", "Scoring inference"),
                                ("holdout_s", "Holdout inference"), ("load_s", "HDFS load")],
                 "UC02 execution time by scale factor", "uc02_execution_time.png",
                 note=" UC02 = unmodified Kit UseCase02.py (Horovod 1 worker, batch 8, 25 epochs).")
    stage_panels(perf, "uc10", [("training_s", "Training"), ("serving_s", "Serving"), ("scoring_s", "Scoring inference"),
                                ("load_s", "HDFS load (train+serve)"), ("scoring_load_s", "HDFS load (scoring)")],
                 "UC10 execution time by scale factor", "uc10_execution_time.png")
    breakdown(perf)
    scaling(perf)
    resource_test(rt)
    uc02_wer(q)
    uc10_accuracy(q)
    uc10_join(ds, q)
    uc02_contamination(q)
    print("figures:", sorted(p.name for p in FIG.glob("*.png")))


if __name__ == "__main__":
    main()
