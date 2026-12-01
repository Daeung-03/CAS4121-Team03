#!/usr/bin/env python3
"""Milestone 3 benchmark runner (executes on the Ubuntu VM).

One invocation = one experiment identified by (workload, scale factor, run id).
Results go to  $PROJECT/experiments/runs/<uc>/sf<N>/<run-id>/  and are written incrementally,
so a failure (OOM, timeout, non-zero exit) still leaves timing.csv and the logs of every
stage that was attempted.  $PROJECT = $TPCX_PROJECT_HOME (default: this repository).

Stages (comma separated, executed in this order when requested):
  load        Kit Driver --phase LOADING  (training + serving raw data -> HDFS; UC02 dir2seq)
  scoring_load  Kit datastore create+load for the scoring split (what the Driver's
              SCORING_LOADING phase runs; executed directly because the Driver's SCORING
              phase would first call PDGF, which cannot run on aarch64)
  training    Kit Driver --phase TRAINING
  serving     Kit Driver --phase SERVING  (+ download of predictions with the Kit download cmd)
  scoring     Driver SCORING-phase commands built from the Driver's own templates:
              inference (serving template on scoring data) -> Kit download -> Kit scoring()
  holdout     UC02 only: same as scoring on the fixed independent holdout set
              (default input: <kit>/output/m3/holdout/uc02-holdout-m3, see --holdout-raw)
  validate    data integrity / quality validation (validate_uc02.py / validate_uc10.py)
Always at the end: Spark event logs, YARN container logs, Driver CSV logs are collected
and collect_metrics.py summarises them.

Timing: every stage is timed externally (time.time() before/after the subprocess; the
subprocess only returns after spark-submit exits, i.e. after all Spark actions incl. the
final write have completed, which handles lazy evaluation).  For Driver phases the
Driver's own SubPhase.WORK metric is also recorded (kit_work_s) - this is the primary,
unified measurement scope for both workloads in Milestone 3.
"""
import argparse
import csv
import datetime as dt
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from string import Template

import yaml

PROJECT = Path(os.environ.get("TPCX_PROJECT_HOME") or Path(__file__).resolve().parents[1])
KIT = PROJECT / "kit"
BENCH = PROJECT / "benchmark"
KIT_PY = KIT / "lib/python-venv/bin/python"
UC02_PY = PROJECT / "runtime/uc02-validated-venv/bin/python"
BASE_CONFIG = PROJECT / "config/kit-spark3-base.yaml"   # built by config/make_kit_configs.sh
EVENT_DIR = PROJECT / "data/spark-events"
YARN_LOG_DIR = PROJECT / "data/yarn/log"
RUNS = PROJECT / "experiments/runs"
STATUS_LOG = PROJECT / "experiments/logs/benchmark_progress.log"
DEFAULT_HOLDOUT = KIT / "output/m3/holdout/uc02-holdout-m3"
STAGE_ORDER = ["load", "scoring_load", "training", "serving", "scoring", "holdout", "validate"]
UC_NUM = {"uc02": 2, "uc10": 10}
RAW_FILES = {"uc02": (["CONVERSATION_AUDIO.csv"], "CONVERSATION_AUDIO"),
             "uc10": (["financial_transactions.csv", "financial_account.csv"], None)}
LABEL = {"uc02": ("transcript", "word_error_rate", "|", 0.5, False),
         "uc10": ("isFraud", "accuracy_score", ",", 0.7, True)}
SOURCE_HASHES = {
    "workload/spark3/pyspark/workload-pyspark/UseCase02.py": "8c510ffb5848996260fc4964d719efa953e3907defd46d2cef675509290e77b3",
    "lib/workload-assembly_2.12-0.1.jar": "b667e21224f7da96c573f0dda58deaea278c5dada87fd21c34c55b932944f9ce",
    "driver/tpcxai-driver/__main__.py": "f4ac92ae05f817145613b4f0ab1de8dab1ad56b2765c5d312a13ef288618c362",
}
TIMING_COLS = ["run_id", "workload", "sf", "stage", "substage", "start_iso", "end_iso", "start_epoch", "end_epoch",
               "wall_s", "kit_work_s", "kit_prep_s", "exit_code", "status", "scope", "note"]


def now_iso(t=None):
    return dt.datetime.fromtimestamp(t or time.time()).astimezone().isoformat(timespec="milliseconds")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def progress(msg):
    line = f"[{now_iso()}] {msg}"
    print(line, flush=True)
    STATUS_LOG.parent.mkdir(parents=True, exist_ok=True)
    with open(STATUS_LOG, "a") as f:
        f.write(line + "\n")


class Run:
    def __init__(self, a):
        self.a = a
        self.uc = a.workload
        self.ucn = UC_NUM[a.workload]
        self.sf_label = f"sf{a.sf}"
        self.dir = RUNS / self.uc / self.sf_label / a.run_id
        self.logs = self.dir / "logs"
        # Kit dir2seq only accepts paths inside the Kit directory -> raw data lives in kit/output/m3
        self.raw = Path(a.raw_root) if a.raw_root else KIT / "output/m3" / self.sf_label / self.uc
        self.hdfs_data = f"m3/{self.sf_label}/{self.uc}/data"
        self.hdfs_run = f"m3/{self.sf_label}/{self.uc}/{a.run_id}"
        self.model_url = a.model_url or f"{self.hdfs_run}/model"
        self.output_url = f"{self.hdfs_run}/output"
        self.env = dict(os.environ)
        self.apps = []  # (stage, app_id)
        self.failed = False

    # ---------- setup ----------
    def setup(self):
        if self.dir.exists():
            sys.exit(f"Refusing to overwrite existing run directory {self.dir}")
        self.logs.mkdir(parents=True, exist_ok=True)
        (self.dir / "spark-events").mkdir(exist_ok=True)
        (self.dir / "yarn").mkdir(exist_ok=True)
        EVENT_DIR.mkdir(parents=True, exist_ok=True)
        envsh = PROJECT / "config/env.sh"
        out = subprocess.run(["bash", "-c", f"source {envsh} && env -0"], capture_output=True).stdout
        self.env = dict(kv.split("=", 1) for kv in out.decode().split("\0") if "=" in kv)
        self.env["PYSPARK_PYTHON"] = str(UC02_PY)
        self.env["PYSPARK_DRIVER_PYTHON"] = str(UC02_PY)
        self.env["PYTHONUNBUFFERED"] = "1"
        self.env["PYTHONFAULTHANDLER"] = "1"
        for rel, digest in SOURCE_HASHES.items():
            actual = sha256(KIT / rel)
            if actual != digest:
                sys.exit(f"Kit source hash mismatch for {rel}: {actual}")
        if self.a.drop_caches:
            chk = subprocess.run(["bash", "-c", self.DROP_CMD], capture_output=True, text=True)
            if chk.returncode != 0:
                sys.exit("drop_caches requested but 'sudo -n tee /proc/sys/vm/drop_caches' failed: "
                         + chk.stderr.strip() + "  (use --no-drop-caches to run without it)")
        self.config = self.dir / f"kit-config-{self.uc}-{self.sf_label}-{self.a.run_id}.yaml"
        if not self.config.exists():
            self.make_config()
        if not (self.dir / "timing.csv").exists():
            with open(self.dir / "timing.csv", "w", newline="") as f:
                csv.writer(f).writerow(TIMING_COLS)
        self.write_metadata()

    def make_config(self):
        cfg = yaml.safe_load(BASE_CONFIG.read_text())
        w = cfg["workload"]
        w["raw_data_url"] = str(self.raw)
        ev = (f" --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://{EVENT_DIR}"
              f" --conf spark.eventLog.compress=false")
        w["engine_base"] = w["engine_base"].rstrip() + ev
        u = w["usecases"][self.ucn]
        u["training_data_url"] = f"{self.hdfs_data}/training"
        u["serving_data_url"] = f"{self.hdfs_data}/serving"
        u["scoring_data_url"] = f"{self.hdfs_data}/scoring"
        u["model_url"] = self.model_url
        u["output_url"] = self.output_url
        u["scoring_output_url"] = f"{self.hdfs_run}/scoring"
        if self.a.executor_cores is not None:
            for key in ("training_engine", "serving_engine"):
                s = u[key]
                assert s.count("--executor-cores 2") == 1, key
                u[key] = s.replace("--executor-cores 2", f"--executor-cores {self.a.executor_cores}")
        self.config.write_text("# Generated by benchmark/run_benchmark.py from "
                               f"{BASE_CONFIG.name}; only paths, Spark event logging"
                               + (" and executor cores" if self.a.executor_cores else "")
                               + " differ.\n" + yaml.safe_dump(cfg, sort_keys=False, width=100000))

    def write_metadata(self):
        cfg = yaml.safe_load(self.config.read_text())
        u = cfg["workload"]["usecases"][self.ucn]
        meta = {
            "run_id": self.a.run_id, "workload": self.uc, "use_case": self.ucn, "scale_factor": self.a.sf,
            "stages_requested": self.a.stages, "tag": self.a.tag, "note": self.a.note,
            "created": now_iso(), "hostname": socket.gethostname(),
            "raw_data_dir_vm": str(self.raw), "hdfs_data": self.hdfs_data, "hdfs_run": self.hdfs_run,
            "model_url": self.model_url, "output_url": self.output_url,
            "kit_config": self.config.name, "kit_config_sha256": sha256(self.config),
            "base_config": str(BASE_CONFIG), "base_config_sha256": sha256(BASE_CONFIG),
            "training_engine": Template(u["training_engine"]).safe_substitute(engine_base=cfg["workload"]["engine_base"], tpcxai_home=KIT),
            "serving_engine": Template(u["serving_engine"]).safe_substitute(engine_base=cfg["workload"]["engine_base"], tpcxai_home=KIT),
            "training_template": u["training_template"], "serving_template": u["serving_template"],
            "executor_cores_override": self.a.executor_cores,
            "kit_source_sha256_verified": SOURCE_HASHES,
            "cache_policy": ("sync + echo 3 > /proc/sys/vm/drop_caches before every measured stage; "
                             if self.a.drop_caches else "no OS page-cache drop; ")
                            + "Spark .cache() exactly as in Kit code; YARN/HDFS daemons kept running between stages",
            "drop_caches": self.a.drop_caches,
            "timing_note": "wall_s = external time.time() around the subprocess; kit_work_s = Kit Driver "
                           "SubPhase.WORK metric (spark-submit process wall time). spark-submit returns only "
                           "after the final Spark action/write, so lazy evaluation is fully included.",
        }
        (self.dir / "metadata.json").write_text(json.dumps(meta, indent=2) + "\n")

    # ---------- OS page cache ----------
    DROP_CMD = "sync && echo 3 | sudo -n /usr/bin/tee /proc/sys/vm/drop_caches > /dev/null"

    def drop_caches(self, stage):
        if not self.a.drop_caches:
            return
        t0, t1, rc = self.sh(self.DROP_CMD, "drop_caches.log")
        self.record(stage, "drop_caches", t0, t1, rc, "sync + drop_caches=3 before stage (not part of stage time)")

    # ---------- YARN container log capture ----------
    def start_log_capture(self):
        self.stop_capture = threading.Event()
        self.capture_thread = threading.Thread(target=self.capture_loop, daemon=True)
        self.capture_thread.start()

    def stop_log_capture(self):
        self.stop_capture.set()
        self.capture_thread.join(timeout=30)
        self.capture_yarn()

    def known_apps(self):
        ids = set()
        for f in self.logs.glob("*.log"):
            try:
                # YARN application IDs printed by spark-submit, e.g. "application_1796014892364_0008";
                # they identify which YARN logs / Spark event logs belong to this run
                ids.update(re.findall(r"application_\d+_\d+", f.read_text(errors="replace")))
            except OSError:
                pass
        return ids

    def capture_yarn(self):
        # YARN deletes local container logs when an application finishes; copy them while running.
        for app in self.known_apps():
            src = YARN_LOG_DIR / app
            if not src.exists():
                continue
            for f in src.rglob("*"):
                if f.is_file() and f.name in ("stdout", "stderr", "prelaunch.out", "prelaunch.err"):
                    dst = self.dir / "yarn" / f.relative_to(YARN_LOG_DIR)
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    try:
                        if not dst.exists() or f.stat().st_size >= dst.stat().st_size:
                            shutil.copyfile(f, dst)
                    except OSError:
                        pass

    def capture_loop(self):
        while not self.stop_capture.wait(3):
            self.capture_yarn()

    def collect_event_logs(self):
        for app in sorted(self.known_apps()):
            for f in EVENT_DIR.glob(app + "*"):
                shutil.copyfile(f, self.dir / "spark-events" / f.name)

    # ---------- execution helpers ----------
    def record(self, stage, substage, t0, t1, rc, scope, kit_work=None, kit_prep=None, note=""):
        status = "success" if rc == 0 else ("timeout" if rc == 124 else "failed")
        with open(self.dir / "timing.csv", "a", newline="") as f:
            csv.writer(f).writerow([self.a.run_id, self.uc, self.a.sf, stage, substage, now_iso(t0), now_iso(t1),
                                    f"{t0:.3f}", f"{t1:.3f}", f"{t1 - t0:.3f}",
                                    "" if kit_work is None else f"{kit_work:.3f}",
                                    "" if kit_prep is None else f"{kit_prep:.3f}", rc, status, scope, note])
        progress(f"{self.uc} {self.sf_label} {self.a.run_id} {stage}/{substage}: {status} rc={rc} "
                 f"wall={t1 - t0:.1f}s" + (f" kit_work={kit_work:.1f}s" if kit_work is not None else ""))
        if rc != 0 and substage != "drop_caches":
            self.failed = True

    def sh(self, cmd, log_name, cwd=None, timeout=None):
        log = self.logs / log_name
        with open(log, "a") as f:
            f.write(f"\n##### {now_iso()} cwd={cwd or KIT}\n##### {cmd}\n")
            f.flush()
            t0 = time.time()
            p = subprocess.Popen(["bash", "-c", cmd], cwd=cwd or KIT, env=self.env, stdout=f,
                                 stderr=subprocess.STDOUT, start_new_session=True)
            try:
                rc = p.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                rc = 124
                f.write(f"\n##### TIMEOUT after {timeout}s: killing process group and YARN applications\n")
                f.flush()
                try:
                    os.killpg(p.pid, signal.SIGTERM)
                    time.sleep(10)
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                # on timeout: kill every YARN application this stage started (IDs printed in its log)
                for app in re.findall(r"application_\d+_\d+", (self.logs / log_name).read_text(errors="replace")):
                    subprocess.run(["yarn", "application", "-kill", app], env=self.env, stdout=f,
                                   stderr=subprocess.STDOUT)
                p.wait()
            t1 = time.time()
            f.write(f"\n##### exit={rc} wall={t1 - t0:.3f}s\n")
        return t0, t1, rc

    def driver_phase(self, phase, stage, timeout=None):
        before = set((KIT / "logs").glob("tpcxai-sf*.csv"))
        cmd = (f"cd {KIT}/driver && {KIT_PY} -m tpcxai-driver -c {self.config} -sf {self.a.sf} "
               f"-uc {self.ucn} --phase {phase} -v")
        t0, t1, rc = self.sh(cmd, f"{stage}.log", cwd=KIT / "driver", timeout=timeout)
        work = prep = None
        new = sorted(set((KIT / "logs").glob("tpcxai-sf*.csv")) - before)
        if new:
            import pandas as pd
            for n in new:
                shutil.copyfile(n, self.logs / f"driver-{stage}-{n.name}")
            try:
                df = pd.read_csv(new[-1])
                rows = df[df["phase"] == f"Phase.{phase}"]
                w = rows[rows["sub_phase"] == "SubPhase.WORK"]["metric"]
                p = rows[rows["sub_phase"] == "SubPhase.PREPARATION"]["metric"]
                work = float(w.sum()) if len(w) else None
                prep = float(p.sum()) if len(p) else None
            except Exception as e:  # keep going; raw log is preserved
                progress(f"could not parse driver csv: {e}")
        text = (self.logs / f"{stage}.log").read_text(errors="replace")
        # the Kit Driver prints "SUCCESS" or "FAILURE" alone on a line after each action; it can print FAILURE
        # and still exit 0, so a line consisting only of "FAILURE" marks the stage as failed
        if rc == 0 and re.search(r"^FAILURE\s*$", text, re.MULTILINE):
            rc = 1  # an action reported FAILURE even though the Driver process exited 0
        return t0, t1, rc, work, prep

    def engine_cmd(self, input_url, output_url, phase_name):
        cfg = yaml.safe_load(self.config.read_text())
        w = cfg["workload"]
        u = w["usecases"][self.ucn]
        engine = Template(u["serving_engine"]).substitute(tpcxai_home=KIT, engine_base=w.get("engine_base", ""))
        return Template(u["serving_template"]).substitute(
            serving_engine=engine, tpcxai_home=KIT, name=u["name"], engine=engine, input=input_url,
            file=RAW_FILES[self.uc][0][0], model=self.model_url, output=output_url, phase=phase_name)

    def download_cmd(self, source, dest_dir, filename):
        # identical to the Kit hdfs datastore 'download' command (awk keeps a single header)
        return (f"mkdir -p {dest_dir} && hdfs dfs -cat {source}/* | "
                "awk 'BEGIN{f=\"\"}{if($0!=f){print $0}if(NR==1){f=$0}}' > " + f"{dest_dir}/{filename}")

    def kit_score(self, labels, preds, out_json):
        col, metric, delim, thr, larger = LABEL[self.uc]
        code = (
            "import sys, json, importlib; sys.path.insert(0, %r); "
            "d = importlib.import_module('tpcxai-driver.__main__'); "
            "r = float(d.scoring(true_labels=%r, pred_labels=%r, label_column=%r, metric_name=%r, delimiter=%r)); "
            "json.dump({'metric': %r, 'value': r, 'threshold': %r, 'larger_is_better': %r, "
            "'threshold_met': (r >= %r) if %r else (r <= %r), 'labels': %r, 'predictions': %r}, open(%r, 'w'), indent=2); "
            "print(%r, r)"
        ) % (str(KIT / "driver"), str(labels), str(preds), col, metric, delim, metric, thr, larger, thr, larger,
             thr, str(labels), str(preds), str(out_json), metric)
        return f"{KIT_PY} -c {shlex.quote(code)}"

    # ---------- stages ----------
    def st_load(self):
        t0, t1, rc, work, prep = self.driver_phase("LOADING", "load", timeout=self.a.timeout)
        self.record("load", "kit_driver_LOADING", t0, t1, rc,
                    "Kit Driver LOADING (training+serving): create dirs + load_hdfs.sh (dir2seq for UC02)",
                    work, prep)

    def st_scoring_load(self, split="scoring", hdfs_dir=None, raw_dir=None, stage="scoring_load"):
        hdfs_dir = hdfs_dir or f"{self.hdfs_data}/{split}"
        raw_dir = Path(raw_dir) if raw_dir else self.raw / split
        files, folder = RAW_FILES[self.uc]
        srcs = [str(raw_dir / f) for f in files] + ([str(raw_dir / folder)] if folder else [])
        if self.uc == "uc10":
            srcs = [str(raw_dir / "financial_transactions.csv"), str(raw_dir / "financial_account.csv")]
        t0, _, rc0 = self.sh(f"tools/spark/create_hdfs.sh {hdfs_dir}", f"{stage}.log")
        _, t1, rc = self.sh(f"tools/spark/load_hdfs.sh {hdfs_dir} {' '.join(srcs)}", f"{stage}.log",
                            timeout=self.a.timeout)
        self.record(stage, "create+load_hdfs", t0, t1, rc or rc0,
                    "Kit hdfs datastore create + load_hdfs.sh for this split (Driver SCORING_LOADING equivalent)")

    def st_training(self):
        t0, t1, rc, work, prep = self.driver_phase("TRAINING", "training", timeout=self.a.timeout)
        self.record("training", "kit_driver_TRAINING", t0, t1, rc,
                    "Kit Driver TRAINING: spark-submit wall time (load+preprocess+train+model save)", work, prep)

    def st_serving(self):
        t0, t1, rc, work, prep = self.driver_phase("SERVING", "serving", timeout=self.a.timeout)
        self.record("serving", "kit_driver_SERVING", t0, t1, rc,
                    "Kit Driver SERVING: spark-submit wall time (load+preprocess+inference+write)", work, prep)
        dest = self.dir / "predictions"
        t0, t1, rc = self.sh(self.download_cmd(f"{self.output_url}/SERVING_1/predictions.csv", dest,
                                               "serving_predictions.csv"), "serving.log")
        self.record("serving", "download_predictions", t0, t1, rc, "Kit download command (hdfs cat | awk)")

    def _inference_and_score(self, stage, input_url, phase_name, labels_path):
        cmd = self.engine_cmd(input_url, self.output_url, phase_name)
        wd = "/tmp" if self.uc == "uc02" else str(KIT)
        t0, t1, rc = self.sh(cmd, f"{stage}.log", cwd=wd, timeout=self.a.timeout)
        self.record(stage, "inference", t0, t1, rc,
                    "spark-submit of the Driver serving template on this split (Driver SCORING INIT action)")
        if rc != 0:
            return
        dest = self.dir / "predictions"
        t0, t1, rc = self.sh(self.download_cmd(f"{self.output_url}/{phase_name}/predictions.csv", dest,
                                               f"{stage}_predictions.csv"), f"{stage}.log")
        self.record(stage, "download_predictions", t0, t1, rc, "Kit download command (hdfs cat | awk)")
        if rc != 0:
            return
        t0, t1, rc = self.sh(self.kit_score(labels_path, dest / f"{stage}_predictions.csv",
                                            self.dir / f"{stage}_metric.json"), f"{stage}.log")
        self.record(stage, "kit_metric", t0, t1, rc, "Kit driver scoring() function (pandas)")

    def st_scoring(self):
        lab = self.raw / "scoring" / (RAW_FILES[self.uc][0][0].split(".")[0] + "_labels.csv")
        self._inference_and_score("scoring", f"{self.hdfs_data}/scoring", "SCORING_1", lab)

    def st_holdout(self):
        hraw = Path(self.a.holdout_raw)
        hdfs_dir = f"m3/holdout/{hraw.name}/data"
        self.st_scoring_load(hdfs_dir=hdfs_dir, raw_dir=hraw, stage="holdout_load")
        self.drop_caches("holdout")
        self._inference_and_score("holdout", hdfs_dir, "HOLDOUT_1", hraw / "CONVERSATION_AUDIO_labels.csv")

    def st_validate(self):
        script = BENCH / ("validate_uc02.py" if self.uc == "uc02" else "validate_uc10.py")
        py = UC02_PY if self.uc == "uc02" else KIT_PY
        extra = f" --holdout-raw {self.a.holdout_raw}" if (self.uc == "uc02" and self.a.holdout_raw) else ""
        t0, t1, rc = self.sh(f"{py} {script} --run-dir {self.dir} --raw {self.raw} --hdfs-data {self.hdfs_data} "
                             f"--model-url {self.model_url}{extra}", "validate.log", timeout=self.a.timeout)
        self.record("validate", "integrity_quality", t0, t1, rc, "validation script (not part of benchmark time)")

    def collect(self):
        try:
            self.collect_event_logs()
        except Exception as e:
            progress(f"event log collection error: {e}")
        t0, t1, rc = self.sh(f"{KIT_PY} {BENCH / 'collect_metrics.py'} --run-dir {self.dir}", "collect.log")
        if rc != 0:
            progress(f"collect_metrics failed rc={rc} (see {self.logs/'collect.log'})")

    def go(self):
        self.setup()
        progress(f"START {self.uc} {self.sf_label} {self.a.run_id} stages={self.a.stages} dir={self.dir}")
        self.start_log_capture()
        requested = self.a.stages.split(",")
        try:
            for st in STAGE_ORDER:
                if st not in requested:
                    continue
                if self.failed and st != "validate" and not self.a.continue_on_error:
                    progress(f"skipping {st} because an earlier stage failed")
                    self.record(st, "skipped", time.time(), time.time(), -1, "not executed: earlier failure")
                    continue
                if st != "validate":
                    self.drop_caches(st)
                getattr(self, "st_" + st)()
        finally:
            self.stop_log_capture()
            self.collect()
            (self.dir / "run_status.json").write_text(json.dumps(
                {"finished": now_iso(), "any_stage_failed": self.failed}, indent=2) + "\n")
            progress(f"END {self.uc} {self.sf_label} {self.a.run_id} failed={self.failed}")


def main():
    ap = argparse.ArgumentParser(description="Run one TPCx-AI UC02/UC10 experiment on the VM (stages: see module docstring).")
    ap.add_argument("--workload", choices=["uc02", "uc10"], required=True)
    ap.add_argument("--sf", type=int, required=True, help="nominal scale factor (1, 3, 10)")
    ap.add_argument("--run-id", required=True, help="run directory name, e.g. run-001 (an existing directory is never overwritten)")
    ap.add_argument("--stages", default="load,scoring_load,training,serving,scoring,validate",
                    help="comma separated subset of " + ",".join(STAGE_ORDER) + " (always executed in this order)")
    ap.add_argument("--executor-cores", type=int,
                    help="override the executor cores of the UC10 training/serving engines (base config: 2); resource test")
    ap.add_argument("--model-url", help="reuse an existing model (HDFS path) instead of training into <run>/model")
    ap.add_argument("--raw-root", help="VM directory with the training/serving/scoring raw data "
                                        "(default: <kit>/output/m3/sf<N>/<workload>)")
    ap.add_argument("--holdout-raw", help="UC02 holdout directory with CONVERSATION_AUDIO.csv, CONVERSATION_AUDIO_labels.csv "
                                          "and CONVERSATION_AUDIO/ (default when the holdout stage is requested: "
                                          "<kit>/output/m3/holdout/uc02-holdout-m3)")
    ap.add_argument("--timeout", type=int, default=None, help="per-stage timeout in seconds")
    ap.add_argument("--tag", default="", help="free-text experiment tag stored in metadata.json")
    ap.add_argument("--note", default="", help="free-text note stored in metadata.json")
    ap.add_argument("--continue-on-error", action="store_true", help="run the remaining stages after a failed stage")
    ap.add_argument("--no-drop-caches", dest="drop_caches", action="store_false",
                    help="do not drop the OS page cache before each measured stage (default: drop)")
    a = ap.parse_args()
    stages = a.stages.split(",")
    unknown = set(stages) - set(STAGE_ORDER)
    if unknown:
        ap.error(f"unknown stage(s): {sorted(unknown)}")
    if "holdout" in stages:
        if a.workload != "uc02":
            ap.error("the holdout stage exists only for uc02")
        a.holdout_raw = a.holdout_raw or str(DEFAULT_HOLDOUT)
    Run(a).go()

if __name__ == "__main__":
    main()
