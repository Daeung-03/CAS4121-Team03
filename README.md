# TPCx-AI UC02 / UC10 Scalability Test on HDFS, YARN and Spark (Team 3)

This repository contains the benchmark automation, analysis code and measured results of Team 3's Milestone 3 report, *Performance Analysis w/ Scalability Test*.

> **Not a TPC Benchmark Result.** Only two of the ten TPCx-AI use cases were run, on a single virtual machine, with one run per condition. The results are an academic exercise and are **not comparable to TPC Benchmark Results** (TPC EULA, clause 4.c).
>
> **The TPCx-AI Kit is not included.** Download it from the TPC (see [Obtaining the TPCx-AI Kit](#obtaining-the-tpcx-ai-kit)).

## Contents

- [Project Overview](#project-overview)
- [System Architecture](#system-architecture)
- [Environment and Prerequisites](#environment-and-prerequisites)
- [Repository Structure](#repository-structure)
- [How to Run](#how-to-run)
- [Experiment Results](#experiment-results)
- [Additional Discussion](#additional-discussion)
- [Limitations](#limitations)
- [References](#references)

---

## Project Overview

The project builds and evaluates an end-to-end big data system for two workloads of **TPCx-AI v2.0.0**. The Kit's workload implementations, model structures and training settings are used unchanged.

| Workload | Task | Implementation in the Kit | Quality metric |
|---|---|---|---|
| **UC02** Customer Conversation Transcription | Speech-to-text on variable-length WAV recordings | PySpark: 26-dim MFCC features (32 ms window / 20 ms stride) → TensorFlow / Horovod BiLSTM-CTC, 25 epochs, batch 8 | Word Error Rate (WER) ≤ 0.500 |
| **UC10** Fraud Detection | Classification of financial transactions | Scala Spark: inner join of transactions and accounts, 2 derived features → Spark MLlib Logistic Regression | Accuracy ≥ 0.700 |

**Data scalability test.** Each workload runs at nominal Scale Factors **SF 1, 3 and 10**.

- The workload code, model settings and resource configuration are held fixed across SFs.
- Each condition is measured once.
- For each SF we compare the actual input volume, the stage execution times, the effective throughput and the model quality.

**Supplementary UC10 resource test.** The executor cores of UC10 at SF 3 are varied over 1, 2 and 4.

---

## System Architecture

```text
 macOS host (Apple M4, 10 cores, 24 GiB)                     UTM VM: Ubuntu 22.04.5 ARM64 (5 vCPU, 15.6 GiB, no swap)
┌──────────────────────────────────────────┐   rsync/SSH   ┌──────────────────────────────────────────────────────────┐
│ Colima (vz + Rosetta) linux/amd64        │──────────────▶│ kit/output/m3/sf<N>/<uc>/  raw data                      │
│  └ Java 8 container: TPCx-AI PDGF        │               │                                                          │
│     generate_data.py, prepare_holdout.py │               │ HDFS  1 NameNode + 1 DataNode (replication 1)            │
│ analysis/  aggregation + figures         │               │ YARN  1 ResourceManager + 1 NodeManager (8 GiB, 4 vcores)│
└──────────────────────────────────────────┘               │ Spark 3.5.9 on YARN (client mode)                        │
                                                           │                                                          │
                                                           │ run_benchmark.py → Kit Driver / Kit templates:           │
                                                           │  load → scoring_load → training → serving → scoring      │
                                                           │  → holdout (UC02) → validate                             │
                                                           └──────────────────────────────────────────────────────────┘
```

**Data generation on the host.** The Kit's data generator, PDGF, loads a native library (JHDF5) that has no Linux ARM64 build. PDGF therefore runs on the host, in an amd64 Java 8 container. The Scoring data is also generated on the host in advance. The VM then runs the Kit's serving template and `scoring()` function on it.

**Workload execution on the VM.**

1. **Loading** writes the Training and Serving data into HDFS (UC02: WAV → SequenceFile).
2. **Scoring data loading** writes the Scoring data into HDFS.
3. **Training**:
   - UC02: MFCC preprocessing in Spark, then a Horovod Keras estimator with 1 worker in one YARN executor.
   - UC10: join, feature preparation and Logistic Regression in Spark.
   - The model is written to HDFS.
4. **Serving** runs inference on the Serving data.
5. **Scoring** runs inference on the Scoring data, followed by the Kit `scoring()` function.
6. **Independent holdout evaluation** (UC02 only) repeats step 5 on a fixed 100-recording set that is disjoint from all Training data.
7. **Validation** checks data integrity, prediction cardinality and overlap.

**Timing.**

- Loading, Training and Serving report the Kit Driver's `SubPhase.WORK` duration.
- Scoring and holdout report the wall time of the inference `spark-submit` subprocess.
- `sync; drop_caches=3` runs before every measured stage. The cache drop is excluded from the stage time.
- Details: [docs/methodology.md](docs/methodology.md).

---

## Environment and Prerequisites

### Versions used

| Component | Version |
|---|---|
| Host | Apple M4 MacBook Air (4 performance + 6 efficiency cores, 24 GiB), macOS, Colima 0.10 + Docker CLI |
| VM | UTM, Ubuntu 22.04.5 LTS aarch64, 5 vCPU, 15.6 GiB RAM, no swap |
| Java | Eclipse Temurin OpenJDK 8u504 (aarch64) |
| Hadoop | 3.4.3 (HDFS + YARN, single node) |
| Spark | 3.5.9, Scala 2.12.18 |
| Python | 3.10.12 (VM); 3.9 with pandas / matplotlib (host analysis) |
| UC02 Python stack | TensorFlow 2.12.1 (CPU), Horovod 0.28.1 (TensorFlow + Gloo, no MPI), PySpark 3.5.9, pyarrow 10.0.1, petastorm 0.12.1, librosa 0.9.2 |
| TPCx-AI Kit | v2.0.0 |

### Obtaining the TPCx-AI Kit

1. **Download.** Download **TPCx-AI Kit v2.0.0** from the TPC website, <https://www.tpc.org> (*TPCx-AI → Download*). This requires accepting the TPC End-User License Agreement.
   - The Kit is not redistributed here. This repository only contains our modifications to the Kit's default Spark configuration, as a patch in `config/kit-patches/`.
2. **Place the Kit** in two locations:
   - **VM:** `<project>/kit/`, where the Kit Driver and the workloads run.
   - **Host:** `<project>/tpcx-ai-v2.0.0/`, where PDGF runs.
3. **Check the version.** `run_benchmark.py` verifies these SHA-256 hashes before every run:

| Kit file | SHA-256 (prefix) |
|---|---|
| `workload/spark3/pyspark/workload-pyspark/UseCase02.py` | `8c510ffb5848996260fc` |
| `lib/workload-assembly_2.12-0.1.jar` | `b667e21224f7da96c573` |
| `driver/tpcxai-driver/__main__.py` | `f4ac92ae05f817145613` |
| `driver/config/default-spark3.yaml` | `79cfac24aa6451c8a181` |

### VM setup (Ubuntu 22.04 ARM64)

Clone the repository on the VM (the examples use `~/tpcx-ai-team3`). Then install the runtimes under `runtime/`:

```bash
sudo apt-get install -y build-essential cmake python3-dev libsndfile1
mkdir -p runtime downloads
# unpack into runtime/: Eclipse Temurin 8u504 (aarch64) -> runtime/java8,
#                       hadoop-3.4.3-aarch64.tar.gz      -> runtime/hadoop,
#                       spark-3.5.9-bin-hadoop3.tgz      -> runtime/spark
cp -n runtime/hadoop/etc/hadoop/* config/hadoop/    # Hadoop defaults; our 4 *-site.xml files are kept
source config/env.sh                                 # JAVA_HOME, HADOOP_HOME, HADOOP_CONF_DIR, SPARK_HOME, PATH
```

**Environment variables.** `config/env.sh` sets `TPCX_PROJECT_HOME` to the repository directory, unless it is already set. The Hadoop XML files refer to `${env.TPCX_PROJECT_HOME}`, so HDFS and YARN data are stored in `<project>/data/`.

Start HDFS and YARN:

```bash
hdfs namenode -format                                # first time only
hdfs --daemon start namenode && hdfs --daemon start datanode
yarn --daemon start resourcemanager && yarn --daemon start nodemanager
hdfs dfsadmin -safemode wait && hdfs dfs -mkdir -p /user/$USER
```

Create the two Python environments:

```bash
# (a) Kit Driver environment (also runs run_benchmark.py, collect_metrics.py, validate_uc10.py)
python3 -m venv --without-pip kit/lib/python-venv           # Ubuntu's python3 has no ensurepip
kit/lib/python-venv/bin/python downloads/get-pip.py
kit/lib/python-venv/bin/pip install -r requirements.txt

# (b) UC02 workload environment (PYSPARK_PYTHON; also runs validate_uc02.py)
python3 -m venv runtime/uc02-validated-venv
runtime/uc02-validated-venv/bin/pip install tensorflow==2.12.1 numpy==1.23.5
HOROVOD_WITH_TENSORFLOW=1 HOROVOD_WITH_GLOO=1 HOROVOD_WITHOUT_MPI=1 HOROVOD_WITHOUT_MXNET=1 \
  runtime/uc02-validated-venv/bin/pip install --no-cache-dir horovod==0.28.1
runtime/uc02-validated-venv/bin/pip install -r requirements-uc02.txt
runtime/uc02-validated-venv/bin/horovodrun --check-build    # TensorFlow [X], Gloo [X]
```

`requirements-uc02.txt` is the `pip freeze` of the environment used in the experiments.

Build the Kit configuration and allow the page-cache drop:

```bash
config/make_kit_configs.sh kit      # Kit default-spark3.yaml + our patch -> config/kit-spark3-base.yaml (SHA-256 checked)
echo "$USER ALL=(root) NOPASSWD: /usr/bin/tee /proc/sys/vm/drop_caches" | sudo tee /etc/sudoers.d/tpcx-drop-caches
```

**Kit configuration.** Compared with the Kit default, the configuration copy changes only the following. The UC02 model code and the training settings are unchanged.

- `spark-submit` instead of `spark3-submit`;
- driver 2 GiB;
- one executor with 6 GiB heap and 1 GiB overhead;
- 2 executor cores for UC10 and UC02 Serving;
- for UC02 Training: 1 core, parallelism 1 and 1 Horovod worker;
- the explicit JAR list of the Kit's `lib/`;
- the existing UC10 JAR name;
- HDFS datastores loaded with the Kit's `load_hdfs.sh`;
- PDGF node parallelism off;
- UC02 batch 8.

**Without the sudo rule.** If you do not add the sudoers rule, pass `--no-drop-caches` to the runner. The OS page cache is then not cleared before each stage.

### Host setup (macOS)

```bash
brew install colima docker
colima start tpcx-pdgf --vm-type vz --vz-rosetta --cpu 4 --memory 6 --disk 30
docker --context colima-tpcx-pdgf build --platform linux/amd64 -t team3-pdgf-amd64:java8 -f config/pdgf-amd64.Dockerfile config
mkdir -p .work && cp -R tpcx-ai-v2.0.0/data-gen .work/pdgf     # PDGF working copy; the Kit itself stays untouched
docker --context colima-tpcx-pdgf run --rm -it --platform linux/amd64 -v "$PWD:/work" -w /work/.work/pdgf \
  team3-pdgf-amd64:java8 java -jar /work/tpcx-ai-v2.0.0/lib/pdgf/pdgf.jar   # read and accept the PDGF licence once
pip3 install -r requirements-analysis.txt
```

**Host environment variables.**

| Variable | Meaning | Default |
|---|---|---|
| `TPCX_DATA_ROOT` | Host data root | `experiments/datasets` |
| `TPCX_VM` | SSH target of the VM, e.g. `user@vm-address` | none (required for transfers) |
| `TPCX_VM_PROJECT` | Project directory on the VM | `tpcx-ai-team3` |

---

## Repository Structure

```text
.
├── benchmark/                  benchmark automation (report Section 1.3)
│   ├── generate_data.py        host: PDGF with the Kit Driver's SF conversion, seeds and split arguments; WAV checks
│   ├── transfer_data.sh        host: rsync to the VM + file-count / byte check
│   ├── prepare_holdout.py      host: 100-recording UC02 holdout, audio- and transcript-disjoint from all Training sets
│   ├── run_benchmark.sh        VM: entry point (Kit Driver Python environment)
│   ├── run_benchmark.py        VM: per-run configuration copy, stage execution, timing.csv, log capture, cache drop
│   ├── collect_metrics.py      VM: Spark event-log summary per application (spark_metrics.json)
│   ├── validate_uc02.py        VM: UC02 data integrity, overlap, prediction 1:1 check, WER files
│   ├── validate_uc10.py        VM: UC10 join cardinality, duplicate / conflicting predictions, accuracy files
│   ├── run_queue.sh            VM: sequential queue of run_benchmark.py argument lines
│   ├── queue_m3.txt            the final Milestone 3 experiment set as a queue
│   └── experiment_matrix.yaml  final experiment conditions
├── analysis/
│   ├── aggregate_results.py    experiments/runs -> experiments/results/*.csv (final run IDs selected explicitly)
│   ├── plot_results.py         experiments/results -> experiments/figures/*.png
│   └── uc02_dataset_profile.py raw UC02 data profile (needs the generated WAV data)
├── config/
│   ├── env.sh                  environment of the VM tools
│   ├── hadoop/                 core-, hdfs-, mapred-, yarn-site.xml (single node)
│   ├── kit-patches/            our changes to the Kit's default-spark3.yaml (+ SHA256SUMS)
│   ├── make_kit_configs.sh     builds config/kit-spark3-base.yaml from your Kit copy
│   └── pdgf-amd64.Dockerfile   Java 8 amd64 image for PDGF
├── experiments/                measured runs, aggregated results, figures, models, supplementary evidence
├── docs/                       methodology.md, report_mapping.md (report figure/table -> file)
└── requirements*.txt           Python environments (Kit Driver, UC02 workload, host analysis)
```

---

## How to Run

The commands below are the ones supported by the scripts. Run `--help` on any Python script for all options.

**Repeating a run.** A run directory is never overwritten. To repeat an experiment that already has a result in `experiments/runs/`, use a new run ID (e.g. `run-002`). Then point `MAIN_RUNS` / `RESOURCE_RUNS` in `analysis/aggregate_results.py` at it.

### 1. Data generation (host)

```bash
python3 benchmark/generate_data.py --workload uc02 --sf 1      # splits training, serving, scoring
python3 benchmark/generate_data.py --workload uc10 --sf 1
# repeat for --sf 3 and --sf 10; output: $TPCX_DATA_ROOT/data/sf<N>/<workload>/<split>/
```

**Retries.** For UC02, every split is checked: each WAV listed in the CSV must exist. A split with missing WAVs is regenerated, up to 3 attempts.

**Load.** Generate only while no measurement runs on the VM.

### 2. Data transfer (host → VM)

```bash
export TPCX_VM=user@vm-address
benchmark/transfer_data.sh uc02 1          # -> <vm project>/kit/output/m3/sf1/uc02/, then file-count/byte check
benchmark/transfer_data.sh uc10 1
```

### 3. Holdout generation (host → VM)

```bash
python3 benchmark/prepare_holdout.py       # -> $TPCX_DATA_ROOT/holdout/uc02-holdout-m3/ (+ manifest.json)
benchmark/transfer_data.sh holdout         # -> <vm project>/kit/output/m3/holdout/uc02-holdout-m3/
```

### 4. UC02 and UC10 runs (VM)

```bash
cd ~/tpcx-ai-team3 && source config/env.sh
# UC10, one SF
benchmark/run_benchmark.sh --workload uc10 --sf 1 --run-id run-002 \
  --stages load,scoring_load,training,serving,scoring,validate
# UC02, one SF (the holdout stage reads kit/output/m3/holdout/uc02-holdout-m3 unless --holdout-raw is given)
benchmark/run_benchmark.sh --workload uc02 --sf 1 --run-id kit-002 \
  --stages load,scoring_load,training,serving,scoring,holdout,validate --tag kit-default
```

Results are written to `experiments/runs/<uc>/sf<N>/<run-id>/`; progress is appended to `experiments/logs/benchmark_progress.log`.

Measured UC02 Training times on this VM:

| SF | Training time |
|---|---|
| 1 | 1.4 h |
| 3 | 3.0 h |
| 10 | 8.3 h |

### 5. All SFs in sequence (VM)

```bash
benchmark/run_queue.sh benchmark/queue_m3.txt     # one experiment at a time; create experiments/STOP_QUEUE to stop
```

`queue_m3.txt` lists the final run IDs; in a fresh clone these directories already exist, so edit the IDs first.

### 6. UC10 resource test (VM)

```bash
benchmark/run_benchmark.sh --workload uc10 --sf 3 --run-id res-c1-002 --executor-cores 1 \
  --stages training,serving --tag resource-cores-1
benchmark/run_benchmark.sh --workload uc10 --sf 3 --run-id res-c4-002 --executor-cores 4 \
  --stages training,serving --tag resource-cores-4
```

The 2-core point is the SF 3 data-scalability run, which uses the base configuration with 2 executor cores.

### 7. Aggregation and figures (host)

```bash
python3 analysis/aggregate_results.py      # -> experiments/results/*.csv
python3 analysis/plot_results.py           # -> experiments/figures/*.png
python3 analysis/uc02_dataset_profile.py --out /tmp/uc02_dataset_profile.json   # optional, needs the raw UC02 data
```

The repository already contains every run directory needed by these two scripts. `aggregate_results.py` reproduces the committed CSV files byte for byte.

---

## Experiment Results

`experiments/` holds all experiment outputs. Its contents and what is kept outside Git are described in [experiments/README.md](experiments/README.md).

| Path | Content |
|---|---|
| `experiments/runs/<uc>/sf<N>/<run-id>/` | Raw evidence of each final run: `timing.csv`, `metadata.json`, `validation.json`, `*_metric.json`, Spark event logs, YARN and Driver logs, UC02 predictions |
| `experiments/results/performance_metrics.csv` | Stage times, input sizes, throughput and ratios to SF 1 |
| `experiments/results/quality_summary.csv` | WER / accuracy, prediction cardinality, Training overlap |
| `experiments/results/dataset_statistics.csv` | Input volume per workload, SF and split |
| `experiments/results/uc10_resource_test.csv` | UC10 SF 3 executor cores 1/2/4: speedup and parallel efficiency |
| `experiments/results/timing_summary.csv`, `spark_summary.csv` | All timed substages (with host generation and transfer); Spark application metrics |
| `experiments/figures/` | Report figures; mapping in [docs/report_mapping.md](docs/report_mapping.md) |

### UC02: Customer Conversation Transcription

Run IDs: SF1 `kit-001`, SF3 `kit-003`, SF10 `kit-001`.

| | SF 1 | SF 3 | SF 10 |
|---|---:|---:|---:|
| Training WAV files (unique audio) | 387 (338) | 798 (626) | 1,965 (1,275) |
| HDFS Loading WORK (s) | 6.002 | 7.409 | 9.914 |
| Training WORK (s) | 4,870.093 | 10,807.749 | 29,865.018 |
| Serving WORK (s) | 74.957 | 93.888 | 147.767 |
| Scoring / holdout inference (s) | 76.781 / 75.882 | 91.587 / 84.907 | 95.286 / 93.509 |
| Scoring WER | 0.216 | 0.624 | 0.290 |
| Independent holdout WER | 0.692 | 0.641 | 0.322 |

**Time growth.** Training grows 2.22× and 6.13× for 2.06× and 5.08× more Training files. Training is about 97–99 % of the measured VM-side stage time.

**Quality.** Holdout WER improves by 53.4 % from SF 1 to SF 10. Only SF 10 meets the WER threshold on the holdout.

### UC10: Fraud Detection

Run ID: `run-001` at every SF.

| | SF 1 | SF 3 | SF 10 |
|---|---:|---:|---:|
| Training transactions | 7,353,840 | 15,160,080 | 55,975,920 |
| HDFS Load (s) | 9.387 | 9.542 | 28.125 |
| Training WORK (s) | 52.653 | 69.690 | 173.068 |
| Serving WORK (s) | 24.251 | 19.450 | 26.127 |
| Scoring inference (s) | 22.435 | 19.230 | 19.588 |
| Training throughput (tx/s) | 139,666 | 217,536 | 323,433 |
| Scoring accuracy | 0.81663 | 0.81612 | 0.81645 |

**Time growth.** Training grows 1.32× and 3.29× for 2.06× and 7.61× more transactions.

**Join cardinality.** The predicted Scoring rows exactly match the expected inner-join cardinality caused by duplicate account keys. At SF 10, 1,040,000 inputs produce 1,154,568 predictions.

### Large files

Some outputs are kept locally and are not committed:

- the UC02 models (500–574 MB each);
- the UC10 prediction CSVs (up to 104.7 MB);
- the generated datasets (up to 4.7 GB per SF).

Their locations, sizes and how to regenerate them are listed in [experiments/README.md](experiments/README.md#what-is-committed-to-git-and-what-is-not).

---

## Additional Discussion

### UC02 Training bottleneck: global padding

**The bottleneck.**

- **Compute-bound.** During SF 10 Training, average VM CPU utilisation is 97.1 % and I/O wait is 0.018 %.
- **Padding waste.** The Kit pads every sample to the longest sequence of the whole dataset. Only 30.6 % of the frames fed to the network at SF 3 are real data.
- **Superlinear growth.** The longest sequence grows with SF. This explains why Training time grows faster than the data.

**Separate short experiment.** A standalone trainer with length bucketing and dynamic padding raised SF 3 Training throughput from 0.83 to 2.78 samples/s (3.35×).

- The submitted benchmark scripts and all main results use the unchanged Kit training implementation.
- The evidence for this discussion is in `experiments/supplementary/uc02_padding/`.

### UC10 resource test: executor-level parallelism

At SF 3, the executor cores were set to 1, 2 and 4. Input, executor count, memory and code were kept fixed.

| Executor cores | 1 | 2 | 4 |
|---|---:|---:|---:|
| Training WORK (s) | 81.674 | 69.690 | 52.444 |
| Serving WORK (s) | 22.292 | 19.450 | 21.182 |
| Training speedup S(p) = T(1)/T(p) | 1.00× | 1.17× | 1.56× |
| Parallel efficiency E(p) = S(p)/p | 100 % | 59 % | 39 % |

The test changes the number of Spark task slots within one VM. YARN does not enforce CPU isolation in this setup.

---

## Limitations

- **Single node.** Everything runs in one virtualised node. Host scheduling, power state and memory pressure can affect elapsed times, although the VM configuration and cache policy are fixed.
- **One run per condition.** No variance or confidence intervals are reported.
- **UC02 data overlap.** The Kit's Scoring data shares 100, 34 and 44 of its 100 recordings with the Training data at SF 1, 3 and 10. Scoring WER is therefore not an independent measure; the independent holdout is reported separately.
- **UC10 data integrity.**
  - Duplicate account keys expand the join, and some transaction IDs receive conflicting predictions.
  - At SF 1 the Scoring transactions share all IDs with Training.
- **Not a TPC result.** The results are not an official, audited TPC Benchmark Result and are not comparable to one.

---

## References

- Transaction Processing Performance Council, *TPC Express AI (TPCx-AI) Standard Specification*, Version 2.0.0, and the TPCx-AI Kit v2.0.0. <https://www.tpc.org/tpcx-ai/>
- TPC End-User License Agreement, distributed with the Kit (`EULA.txt`).
- Apache Hadoop 3.4.3, <https://hadoop.apache.org/>; Apache Spark 3.5.9, <https://spark.apache.org/>; Horovod 0.28.1, <https://horovod.ai/>; TensorFlow 2.12, <https://www.tensorflow.org/>.
