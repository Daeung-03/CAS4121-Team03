# experiments/

Everything produced by the Milestone 3 experiments.

- Final runs use one run per condition.
- Measured files are kept exactly as the runs wrote them. Nothing here was edited after measurement.
- Only `results/` and `figures/` are regenerated, by `analysis/aggregate_results.py` and `analysis/plot_results.py`.

## Layout

```text
experiments/
├── runs/                      final runs (selected explicitly in analysis/aggregate_results.py)
│   ├── uc02/sf1/kit-001/      UC02, unmodified Kit UseCase02.py (tag kit-default)
│   ├── uc02/sf3/kit-003/
│   ├── uc02/sf10/kit-001/
│   ├── uc02/sf*/kit-*-yarnlog/  YARN executor logs of the UC02 Training application (Keras epoch progress)
│   ├── uc10/sf{1,3,10}/run-001/ UC10 data scalability
│   └── uc10/sf3/res-c{1,4}-001/ UC10 resource test, executor cores 1 and 4 (2 cores = uc10/sf3/run-001)
├── results/                   aggregated CSV files (analysis/aggregate_results.py)
├── figures/                   report figures (analysis/plot_results.py)
├── datasets/                  data-generation records, transfer log, UC02 profile, holdout manifest
├── models/                    trained models copied from HDFS
├── logs/                      runner progress log, queue log, UC02 run log (host/ = host-side logs)
├── environment.json           host and VM hardware/software inventory collected during the experiments
├── supplementary/
│   ├── uc02_padding/          evidence for the UC02 Training bottleneck and the separate dynamic-padding experiment
│   └── resource_monitoring/   1 s CPU / memory / disk monitoring summaries and timelines (diagnostic only)
└── archive/                   local only: failed attempts, Milestone 2 runs, earlier aggregates, removed code
```

### Files of one run directory

| File | Content |
|---|---|
| `timing.csv` | Every (sub)stage, including cache drops, failures and skips. `wall_s` is the external time; `kit_work_s` is Kit Driver `SubPhase.WORK` |
| `metadata.json` | Run conditions, Kit source hashes, engine commands, HDFS paths |
| `kit-config-*.yaml` | The Kit configuration actually used. Derived from the Kit, so not committed (see below) |
| `validation.json`, `audio_hashes.json` | Data-integrity and quality checks (UC02 also includes the Keras epoch log) |
| `scoring_metric.json`, `holdout_metric.json` | Kit `scoring()` result: WER or accuracy |
| `spark_metrics.json`, `workload_internal_times.json` | Spark event-log summary per application; the Kit's own printed timers |
| `spark-events/`, `yarn/`, `logs/` | Raw Spark event logs, YARN container logs, Driver/stage logs, Driver CSV logs |
| `predictions/` | Serving, Scoring and holdout predictions |
| `resources.csv`, `resource_summary.*` | 1 s VM resource samples and per-stage summary. Collected by the monitor that the experiments used; this monitor is no longer part of the pipeline |

## What is committed to Git and what is not

| Kept locally, not in Git | Size | Where else it exists / how to obtain it |
|---|---|---|
| `models/uc02/sf1/kit-001`, `sf3/kit-003`, `sf10/kit-001` (Kit `uc02.spark.model` + Horovod run/tmp files) | 500 MB, 520 MB, 574 MB | HDFS `/user/<vm-user>/m3/sf<N>/uc02/<run-id>/model` and a backup copy on the VM. Retrain with `benchmark/run_benchmark.sh` (UC02 rows of `benchmark/queue_m3.txt`) |
| `runs/uc10/**/predictions/*.csv` | 13.8–104.7 MB each, 261 MB total (SF10 Serving 104.7 MB exceeds GitHub's 100 MB limit) | HDFS `m3/sf<N>/uc10/<run-id>/output`. Prediction counts and checks are in `validation.json` |
| Raw generated data (WAV / CSV) | UC02 37 / 65 / 147 MB, UC10 0.7 / 1.3 / 4.7 GB for SF 1 / 3 / 10 | VM `<project>/kit/output/m3/sf<N>/<uc>/` and the team's external host disk. Regenerate with `benchmark/generate_data.py` (TPC PDGF; not redistributed) |
| `datasets/holdout/uc02-holdout-m3/` WAV + CSV | 7.4 MB | Regenerate with `benchmark/prepare_holdout.py`. `manifest.json` (selection, SHA-256 of every WAV) is committed |
| `**/kit-config-*.yaml` | small | Derived from the TPC Kit configuration. `metadata.json` of each run holds the effective engine commands |
| `archive/` | 640 MB | Local only. Failed and aborted attempts, Milestone 2 runs, aggregates and figures from before the cleanup, Korean working notes, removed experimental code, smoke tests of the cleaned-up code |
| `logs/host/` | 0.1 MB | Host-side generation and watch logs |

Everything else under `experiments/` is committed: about 69 MB, with the largest file at 9.2 MB.

**Larger artefacts.** Git LFS or a GitHub Release asset could publish the UC02 models or the UC10 predictions. Neither is set up; this is a team decision.

**TPC data.** The PDGF-generated data comes from TPC software. Before redistributing it, check the TPC EULA.

## supplementary/uc02_padding

This folder holds the evidence for report Section 3.4, *UC02 Training Bottleneck: Global Padding*. The main results use only the unchanged Kit training.

| Path | Content |
|---|---|
| `../../runs/uc02/sf10/kit-001/resource_summary.csv` | SF10 Training: VM CPU 97.082 %, I/O wait 0.018 % (row `training`) |
| `uc02_padding_profile.json` | Useful / fed frames under Kit fixed padding: SF1 35.2 %, SF3 30.6 %, SF10 28.6 % |
| `candidates/` | Short SF3 trainer measurements A–G (B = dynamic padding, batch 8: 2.777 samples/s) |
| `kit_step_baseline_sf3_aborted-003/` | Kit Horovod SF3 attempt whose epoch-2 steps give 9.64 s/step = 0.83 samples/s. It was stopped after epoch 2 and is not a main result |
| `dynamic_padding_runs/sf{1,3,10}/opt-001/` | Full 25-epoch runs of the standalone dynamic-padding trainer, with Kit preprocessing / Serving / Scoring |
| `gpu_metal/` | Metal GPU and macOS native CPU probes (not adopted) |
| `uc02_kit_epoch_curve.csv`, `figures/` | Per-epoch time and loss of the Kit runs; figures drawn before the cleanup |

The standalone trainer is not part of the submitted code. Its original source is kept locally in `archive/removed_code/benchmark/uc02_opt/`.
