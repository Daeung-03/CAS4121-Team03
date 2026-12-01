#!/usr/bin/env python3
"""Summarise one run directory: Spark event-log metrics and the Kit workloads' own timers.

Stage execution times are recorded by run_benchmark.py in timing.csv (Kit Driver SubPhase.WORK and
subprocess wall times); this script maps every Spark application to its benchmark stage.

Outputs (in the run dir):
  spark_metrics.json            per Spark application: duration, executors/cores, jobs, stages,
                                task-time breakdown, GC, shuffle, spill, I/O; mapped to a stage
  workload_internal_times.json  the Kit workloads' own printed timers (load/pre-process/train/serve)
"""
import argparse
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd

TOP_STAGES = {("load", "kit_driver_LOADING"), ("scoring_load", "create+load_hdfs"), ("training", "kit_driver_TRAINING"),
              ("serving", "kit_driver_SERVING"), ("scoring", "inference"), ("holdout_load", "create+load_hdfs"),
              ("holdout", "inference")}


def parse_eventlog(path: Path):
    app = {"file": path.name, "executors": {}, "jobs": {}, "stages": [], "tasks": 0, "failed_tasks": 0}
    tm = {"executor_run_time_s": 0.0, "executor_cpu_time_s": 0.0, "jvm_gc_time_s": 0.0,
          "shuffle_read_bytes": 0, "shuffle_write_bytes": 0, "shuffle_fetch_wait_s": 0.0, "shuffle_write_time_s": 0.0,
          "memory_bytes_spilled": 0, "disk_bytes_spilled": 0, "input_bytes": 0, "input_records": 0,
          "output_bytes": 0, "output_records": 0, "peak_execution_memory_max": 0, "result_size_bytes": 0}
    per_stage = {}
    durations = []
    props = {}
    with open(path, errors="replace") as f:
        for line in f:
            try:
                e = json.loads(line)
            except ValueError:
                continue
            ev = e.get("Event")
            if ev == "SparkListenerApplicationStart":
                app.update(name=e.get("App Name"), app_id=e.get("App ID"), start_ms=e.get("Timestamp"))
            elif ev == "SparkListenerApplicationEnd":
                app["end_ms"] = e.get("Timestamp")
            elif ev == "SparkListenerEnvironmentUpdate":
                sp = e.get("Spark Properties", {})
                props = dict(sp) if isinstance(sp, list) else sp
            elif ev == "SparkListenerExecutorAdded":
                app["executors"][e["Executor ID"]] = e.get("Executor Info", {}).get("Total Cores")
            elif ev == "SparkListenerJobStart":
                app["jobs"][e["Job ID"]] = {"submit_ms": e.get("Submission Time")}
            elif ev == "SparkListenerJobEnd":
                j = app["jobs"].setdefault(e["Job ID"], {})
                j["end_ms"] = e.get("Completion Time")
                j["result"] = (e.get("Job Result") or {}).get("Result")
            elif ev == "SparkListenerStageCompleted":
                si = e["Stage Info"]
                s = per_stage.setdefault(si["Stage ID"], {})
                s.update(stage_id=si["Stage ID"], attempt=si.get("Stage Attempt ID"), name=si.get("Stage Name"),
                         num_tasks=si.get("Number of Tasks"),
                         duration_s=((si.get("Completion Time") or 0) - (si.get("Submission Time") or 0)) / 1000.0,
                         failure=si.get("Failure Reason"))
            elif ev == "SparkListenerTaskEnd":
                ti, m = e.get("Task Info", {}), e.get("Task Metrics") or {}
                app["tasks"] += 1
                if ti.get("Failed"):
                    app["failed_tasks"] += 1
                d = ((ti.get("Finish Time") or 0) - (ti.get("Launch Time") or 0)) / 1000.0
                durations.append(d)
                s = per_stage.setdefault(e.get("Stage ID"), {"stage_id": e.get("Stage ID")})
                sr, sw = m.get("Shuffle Read Metrics", {}), m.get("Shuffle Write Metrics", {})
                im, om = m.get("Input Metrics", {}), m.get("Output Metrics", {})
                vals = {
                    "executor_run_time_s": m.get("Executor Run Time", 0) / 1000.0,
                    "executor_cpu_time_s": m.get("Executor CPU Time", 0) / 1e9,
                    "jvm_gc_time_s": m.get("JVM GC Time", 0) / 1000.0,
                    "shuffle_read_bytes": sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0),
                    "shuffle_write_bytes": sw.get("Shuffle Bytes Written", 0),
                    "shuffle_fetch_wait_s": sr.get("Fetch Wait Time", 0) / 1000.0,
                    "shuffle_write_time_s": sw.get("Shuffle Write Time", 0) / 1e9,
                    "memory_bytes_spilled": m.get("Memory Bytes Spilled", 0),
                    "disk_bytes_spilled": m.get("Disk Bytes Spilled", 0),
                    "input_bytes": im.get("Bytes Read", 0), "input_records": im.get("Records Read", 0),
                    "output_bytes": om.get("Bytes Written", 0), "output_records": om.get("Records Written", 0),
                    "result_size_bytes": m.get("Result Size", 0),
                }
                for k, v in vals.items():
                    tm[k] += v
                    s[k] = s.get(k, 0) + v
                tm["peak_execution_memory_max"] = max(tm["peak_execution_memory_max"], m.get("Peak Execution Memory", 0))
                s["task_seconds"] = s.get("task_seconds", 0) + d
    app["duration_s"] = ((app.get("end_ms") or 0) - (app.get("start_ms") or 0)) / 1000.0 if app.get("end_ms") else None
    app["task_metrics_total"] = {k: (round(v, 3) if isinstance(v, float) else v) for k, v in tm.items()}
    if durations:
        a = np.array(durations)
        app["task_duration_s"] = {"count": int(a.size), "mean": round(float(a.mean()), 3), "p50": round(float(np.median(a)), 3),
                                  "p95": round(float(np.quantile(a, 0.95)), 3), "max": round(float(a.max()), 3),
                                  "sum": round(float(a.sum()), 3)}
    jobs = [j for j in app["jobs"].values() if j.get("end_ms") and j.get("submit_ms")]
    app["num_jobs"] = len(app["jobs"])
    app["jobs_total_s"] = round(sum((j["end_ms"] - j["submit_ms"]) / 1000.0 for j in jobs), 3)
    app["jobs"] = [{"job_id": k, **v, "duration_s": ((v.get("end_ms") or 0) - (v.get("submit_ms") or 0)) / 1000.0}
                   for k, v in sorted(app["jobs"].items())]
    app["stages"] = [per_stage[k] for k in sorted(per_stage, key=lambda x: (x is None, x))]
    app["num_executors"] = len([k for k in app["executors"] if k != "driver"])
    app["executor_total_cores"] = sum(v or 0 for k, v in app["executors"].items() if k != "driver")
    keep = ["spark.executor.cores", "spark.executor.memory", "spark.executor.instances", "spark.driver.memory",
            "spark.executor.memoryOverhead", "spark.default.parallelism", "spark.sql.shuffle.partitions",
            "spark.task.cpus", "spark.master", "spark.submit.deployMode", "spark.serializer", "spark.app.name"]
    app["spark_properties"] = {k: props.get(k) for k in keep if k in props}
    return app


# Timers that the Kit workloads print to stdout, one per line, in two formats:
#   UC02 (Python):  "load time:\t 3.94"                  -> plain seconds
#   UC10 (Scala):   "(train time:\t,PT33.447560817S)"    -> java.time.Duration (ISO-8601 "PT<seconds>S")
# group 1 = timer name, group 2 = optional "PT" prefix, group 3 = seconds. re.M: ^/$ match at every line.
INTERNAL = re.compile(r"^\(?(load time|pre-process time|train time|serve time):\s*,?\s*(PT)?([\d.]+)S?\)?\s*$", re.M)


def main():
    ap = argparse.ArgumentParser(description="Summarise Spark event logs and Kit timers of one run directory.")
    ap.add_argument("--run-dir", type=Path, required=True)
    a = ap.parse_args()
    run = a.run_dir
    timing = pd.read_csv(run / "timing.csv") if (run / "timing.csv").exists() else pd.DataFrame()
    apps = []
    for f in sorted((run / "spark-events").glob("application_*")):
        try:
            app = parse_eventlog(f)
        except Exception as e:  # keep partial information
            app = {"file": f.name, "error": str(e)}
        if app.get("start_ms") and not timing.empty:
            s = app["start_ms"] / 1000.0
            m = timing[(timing.start_epoch <= s) & (timing.end_epoch >= s)]
            m = m[[(x, y) in TOP_STAGES for x, y in zip(m.stage, m.substage)]]
            app["benchmark_stage"] = m.stage.iloc[0] if len(m) else None
        apps.append(app)
    (run / "spark_metrics.json").write_text(json.dumps(apps, indent=2, default=str) + "\n")

    internal = {}
    for log in sorted((run / "logs").glob("*.log")):
        hits = [(m.group(1), float(m.group(3))) for m in INTERNAL.finditer(log.read_text(errors="replace"))]
        if hits:
            internal[log.stem] = [{"timer": k, "seconds": v} for k, v in hits]
    (run / "workload_internal_times.json").write_text(json.dumps(internal, indent=2) + "\n")
    print(f"spark apps={len(apps)} internal timers={sum(len(v) for v in internal.values())}")


if __name__ == "__main__":
    main()
