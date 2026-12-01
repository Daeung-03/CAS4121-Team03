# Report ↔ repository mapping

Where each element of *Team3 Report 03: Performance Analysis w/ Scalability Test* comes from.
All paths are relative to the repository root.

## Section 1.3: Experiment scripts and pipeline

| Report step | Files |
|---|---|
| 1. Data generation and transfer | `benchmark/generate_data.py`, `benchmark/transfer_data.sh` |
| 2. Evaluation data preparation | `benchmark/prepare_holdout.py` (then `benchmark/transfer_data.sh holdout`) |
| 3. Workload execution | `benchmark/run_benchmark.sh` → `benchmark/run_benchmark.py` (stage order `load → scoring_load → training → serving → scoring → holdout → validate`) |
| 4. Measurement and collection | `benchmark/run_benchmark.py` (`timing.csv`, configuration copy, Driver/YARN logs), `benchmark/collect_metrics.py` (Spark event-log summary) |
| 5. Validation and aggregation | `benchmark/validate_uc02.py`, `benchmark/validate_uc10.py`, `analysis/aggregate_results.py`, `analysis/plot_results.py` |
| Experiment conditions | `benchmark/experiment_matrix.yaml`, `benchmark/queue_m3.txt` |

## Figures

| Report | Content | Repository file |
|---|---|---|
| Figure 1 | Workload execution and timing collection | `benchmark/run_benchmark.py`, `Run.driver_phase()`, **lines 291–314** |
| Figure 2 | Successful UC02 SF3 run (timing.csv) | `experiments/runs/uc02/sf3/kit-003/timing.csv` |
| Figure 3 | UC02 stage execution times | `experiments/figures/uc02_execution_time.png` |
| Figure 4 | UC10 stage execution times | `experiments/figures/uc10_execution_time.png` |
| Figure 5 | Stage breakdown | `experiments/figures/stage_breakdown.png` |
| Figure 6 | Training growth vs input growth | `experiments/figures/scaling_vs_linear.png` |
| Figure 7 | UC02 Scoring and holdout WER | `experiments/figures/uc02_wer.png` |
| Figure 8 | UC10 executor-core speedup / efficiency | `experiments/figures/uc10_resource_scaling.png` |
| (not in the report) | UC10 accuracy, UC10 join cardinality, UC02 audio overlap | `experiments/figures/uc10_accuracy.png`, `uc10_join_cardinality.png`, `uc02_data_contamination.png` |

## Tables and values

| Report | Source |
|---|---|
| Table 1 (UC02 data and results) | `experiments/results/dataset_statistics.csv` (files, unique audio, duration), `performance_metrics.csv` (stage times), `quality_summary.csv` (WER) |
| Table 2 (UC10 data and results) | `dataset_statistics.csv` (transactions, accounts, HDFS bytes), `performance_metrics.csv` (stage times, throughput) |
| Table 3 (UC10 quality and integrity) | `quality_summary.csv` (`scoring_pred_*`, `scoring_value`, `scoring_accuracy_first_pred_per_id`, `txid_overlap_training_scoring`) |
| Table 4 (UC10 executor cores) | `experiments/results/uc10_resource_test.csv` |
| 3.1 "Training ≈ 97–99 % of VM-side stage time" | `performance_metrics.csv`, column `training_share_of_vm_stage_time_pct` (96.8 / 98.2 / 99.1) |
| 3.2 growth ratios, per-file / per-transaction time | `performance_metrics.csv`, columns `*_vs_sf1`, `training_s_per_file_vs_sf1`, `training_s_per_tx_vs_sf1` |
| 3.3 UC02 overlap 100 / 34 / 44, holdout 0 | `quality_summary.csv` (`scoring_rows_audio_in_training`, `holdout_rows_audio_in_training`, `holdout_rows_transcript_in_training`) |
| 3.4 CPU 97.1 %, I/O wait 0.018 % (UC02 SF10 Training) | `experiments/runs/uc02/sf10/kit-001/resource_summary.csv` (row `training`, columns `cpu_util_mean_pct`, `cpu_iowait_mean_pct`); raw 1 s samples in `resources.csv` of the same run |
| 3.4 30.6 % useful frames at SF3 | `experiments/supplementary/uc02_padding/uc02_padding_profile.json` (`items.sf3.padding_efficiency_kit_fixed`) |
| 3.4 0.83 → 2.78 samples/s (3.35×) | 0.83 = 8 / 9.64 s per step, Kit epoch-2 steps of `experiments/supplementary/uc02_padding/kit_step_baseline_sf3_aborted-003/` (YARN log); 2.78 = `candidates/B_dynamic_b8_25steps.json` (`samples_per_s_excl_first`) |
