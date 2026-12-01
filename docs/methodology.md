# Measurement methodology

## Experiment identity

One experiment = one invocation of `benchmark/run_benchmark.py` for a (workload, scale factor, run ID) triple.
The runner refuses to reuse an existing run directory, so measured results are never overwritten.

| Item | Per-run location |
|---|---|
| Local results | `experiments/runs/<uc>/sf<N>/<run-id>/` |
| HDFS input (shared by all runs of an SF) | `m3/sf<N>/<uc>/data/{training,serving,scoring}` |
| HDFS model / output (per run) | `m3/sf<N>/<uc>/<run-id>/{model,output,scoring}` |
| UC02 holdout input in HDFS | `m3/holdout/uc02-holdout-m3/data` |

## Kit configuration

`config/make_kit_configs.sh` rebuilds `config/kit-spark3-base.yaml` from the Kit's
`driver/config/default-spark3.yaml` plus `config/kit-patches/kit-spark3-base.patch` and checks its SHA-256.
For every run, `run_benchmark.py` writes `kit-config-<uc>-sf<N>-<run-id>.yaml` into the run directory with
only these changes:

- HDFS data/model/output paths of the run;
- Spark event logging (`spark.eventLog.enabled=true`, written to `data/spark-events`);
- for the resource test, the executor cores of the UC10 training/serving engines (`--executor-cores`).

Before each run the SHA-256 of the Kit's `UseCase02.py`, `lib/workload-assembly_2.12-0.1.jar` and
`driver/tpcxai-driver/__main__.py` is verified; the workload code is never modified.

## Stages and timing scope

| Stage | What runs | Reported time |
|---|---|---|
| `load` | Kit Driver `--phase LOADING` (Training + Serving data to HDFS; UC02 WAV → SequenceFile) | Driver `SubPhase.WORK` |
| `scoring_load` | Kit `create_hdfs.sh` + `load_hdfs.sh` for the Scoring split | subprocess wall time |
| `training` | Kit Driver `--phase TRAINING` | Driver `SubPhase.WORK` |
| `serving` | Kit Driver `--phase SERVING` + Kit download command | Driver `SubPhase.WORK` |
| `scoring` | Driver serving template on the Scoring data → Kit download → Kit `scoring()` | `spark-submit` wall time of the inference |
| `holdout` (UC02) | same as `scoring` on the independent holdout | `spark-submit` wall time of the inference |
| `validate` | `validate_uc02.py` / `validate_uc10.py` | not a benchmark time |

- `spark-submit` returns only after the final Spark action and write, so lazy evaluation is fully included.
- Every row of `timing.csv` keeps the external wall time (`wall_s`) next to the Driver metric (`kit_work_s`).
- Failed and skipped stages are recorded with their exit code.

## Cache and concurrency policy

- Before every measured stage, `sync; echo 3 > /proc/sys/vm/drop_caches` is executed. This requires
  `sudo -n /usr/bin/tee /proc/sys/vm/drop_caches`, or the run must use `--no-drop-caches`.
  - The cache drop is recorded as its own `timing.csv` row and is not part of the stage time.
- One experiment runs at a time (`benchmark/run_queue.sh` waits 20 s between experiments).
- Host-side data generation is never run during a VM measurement.

## Data generation rules (host)

`generate_data.py` executes exactly the PDGF command lines that the Kit Driver would build.

| Item | Value |
|---|---|
| Internal SF | `get_estimated_sf_for_size` of the Kit Driver: SF 1 → 0.5, SF 3 → 2.125, SF 10 → 12.875 |
| Training seed | 1234 |
| Serving seed | 1235 |
| Scoring seed | 1234 + int(internal SF) = 1234 / 1236 / 1246, generated at PDGF SF 1 |
| UC02 table | `CONVERSATION_AUDIO` |
| UC10 tables | `financial_account`, `financial_transactions` |

Retries and checks:

- For UC02, every split is checked: the number of CSV rows must equal the number of WAV files.
- A split with missing WAVs is regenerated, up to 3 attempts. The failed output is kept as `*.failed-attemptN`.

## Validation checks

| Workload | Checks (written to `validation.json`) |
|---|---|
| UC02 | per split: rows, unique audio SHA-256, duration, bytes, SequenceFile and HDFS size; audio/transcript overlap of Serving, Scoring and holdout with Training; one-to-one prediction IDs; Kit WER; Keras epoch log of the Training container |
| UC10 | per split: rows, account-key multiplicities, expected inner-join rows; prediction rows vs expected join cardinality, duplicate and conflicting prediction IDs; Training/Scoring transaction-ID overlap; Kit accuracy and diagnostic first-prediction-per-ID accuracy |

## Independent UC02 holdout

`prepare_holdout.py` builds the holdout as follows:

1. **Candidates**: it uses unmodified-PDGF Scoring-style generations with predeclared seeds 20261110, 20261111, ….
2. **Order**: candidates are taken in seed order, then in original row order.
3. **Selection**: a row is selected when its WAV SHA-256 is absent from every Training set and has not been selected before. Model outputs are never used for selection.
4. **Size**: selection stops at the first 100 rows.

The result has 100 rows with 0 shared audio hashes and 0 identical transcripts across the SF1, SF3 and SF10 Training sets (`experiments/datasets/holdout/uc02-holdout-m3/manifest.json`).
