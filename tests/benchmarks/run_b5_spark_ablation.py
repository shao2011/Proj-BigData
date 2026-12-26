"""Orchestrator for B5 Spark Batch Optimization A/B Test."""

import csv
import json
import os
import subprocess
import sys
import time

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b5_spark_ablation.csv")
MODES = ["v16_full", "no_cache", "no_broadcast", "no_aqe"]


def run(cmd, check=True, capture=False):
    return subprocess.run(cmd, check=check, text=True, capture_output=capture)


def parse_event_log(app_id: str) -> dict:
    py_script = f"""
import json, os, sys
path = '/tmp/spark-events/{app_id}'
if not os.path.exists(path):
    print(json.dumps({{}}))
    sys.exit(0)
shuf_read = 0
shuf_write = 0
mem_spill = 0
disk_spill = 0
exec_run_ms = 0
tasks = 0
stages = set()
with open(path, 'r', encoding='utf-8') as f:
    for line in f:
        try:
            ev = json.loads(line)
        except Exception:
            continue
        if ev.get('Event') == 'SparkListenerTaskEnd':
            te = ev.get('Task End Reason', {{}})
            if te.get('Reason') != 'Success':
                continue
            tm = ev.get('Task Metrics', {{}}) or {{}}
            sr = tm.get('Shuffle Read Metrics', {{}}) or {{}}
            sw = tm.get('Shuffle Write Metrics', {{}}) or {{}}
            shuf_read += int(sr.get('Remote Bytes Read', 0)) + int(sr.get('Local Bytes Read', 0))
            shuf_write += int(sw.get('Shuffle Bytes Written', 0))
            mem_spill += int(tm.get('Memory Bytes Spilled', 0))
            disk_spill += int(tm.get('Disk Bytes Spilled', 0))
            exec_run_ms += int(tm.get('Executor Run Time', 0))
            tasks += 1
            stages.add(ev.get('Stage ID'))
print(json.dumps({{
    'shuffle_read_gb': round(shuf_read / (1024**3), 4),
    'shuffle_write_gb': round(shuf_write / (1024**3), 4),
    'mem_spill_mb': round(mem_spill / (1024**2), 2),
    'disk_spill_mb': round(disk_spill / (1024**2), 2),
    'exec_run_sec': round(exec_run_ms / 1000.0, 2),
    'tasks_ok': tasks,
    'stages_ok': len(stages),
}}))
"""
    res = run(["docker", "exec", "lambda-spark-master", "python3", "-c", py_script], capture=True, check=False)
    try:
        return json.loads(res.stdout.strip())
    except Exception:
        return {}


def main() -> int:
    fieldnames = [
        "mode", "app_id", "rows_processed", "wall_sec", "spark_internal_sec",
        "delta_vs_v16_pct", "shuffle_read_gb", "shuffle_write_gb",
        "mem_spill_mb", "disk_spill_mb", "exec_run_sec", "tasks_ok", "stages_ok",
        "plan_has_bhj", "plan_has_smj", "plan_has_aqe", "anomalies_count",
    ]
    rows = []
    baseline_sec = None

    for mode in MODES:
        meta_path = f"/tmp/b5_meta_{mode}.json"
        print(f"\n=== [B5] Running mode={mode} ===", flush=True)
        run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", "/tmp/bench_b5_silver"], check=False)
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", meta_path], check=False)

        t0 = time.time()
        cmd = [
            "docker", "exec", "lambda-spark-master", "bash", "-c",
            f"mkdir -p /tmp/spark-events && PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps "
            f"/opt/spark/bin/spark-submit "
            f"--master spark://spark-master:7077 "
            f"--executor-memory 6g "
            f"--driver-memory 4g "
            f"--conf spark.jars.ivy=/tmp/.ivy2-bench "
            f"--conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs "
            f"/workspace/project/tests/benchmarks/b5_batch_ablation_job.py "
            f"--mode {mode} --meta-out {meta_path} "
            f"> /tmp/b5_{mode}.log 2>&1"
        ]
        res = run(cmd, check=False)
        wall_sec = round(time.time() - t0, 3)

        if res.returncode != 0:
            tail = run(["docker", "exec", "lambda-spark-master", "tail", "-n", "40", f"/tmp/b5_{mode}.log"], capture=True, check=False)
            print(f"[B5] ERROR in mode={mode}:\n{tail.stdout}", flush=True)
            raise RuntimeError(f"B5 failed for {mode}")

        meta_res = run(["docker", "exec", "lambda-spark-master", "cat", meta_path], capture=True)
        meta = json.loads(meta_res.stdout)
        ev = parse_event_log(meta["app_id"])

        if mode == "v16_full":
            baseline_sec = meta["spark_internal_sec"]
        delta_pct = round(((meta["spark_internal_sec"] - baseline_sec) / baseline_sec) * 100.0, 2) if baseline_sec else 0.0

        row = {
            "mode": mode,
            "app_id": meta["app_id"],
            "rows_processed": meta["rows_processed"],
            "wall_sec": wall_sec,
            "spark_internal_sec": meta["spark_internal_sec"],
            "delta_vs_v16_pct": delta_pct,
            "shuffle_read_gb": ev.get("shuffle_read_gb", 0.0),
            "shuffle_write_gb": ev.get("shuffle_write_gb", 0.0),
            "mem_spill_mb": ev.get("mem_spill_mb", 0.0),
            "disk_spill_mb": ev.get("disk_spill_mb", 0.0),
            "exec_run_sec": ev.get("exec_run_sec", 0.0),
            "tasks_ok": ev.get("tasks_ok", 0),
            "stages_ok": ev.get("stages_ok", 0),
            "plan_has_bhj": meta["plan_has_broadcast_hash_join"],
            "plan_has_smj": meta["plan_has_sort_merge_join"],
            "plan_has_aqe": meta["plan_has_aqe"],
            "anomalies_count": meta["counts"]["anomalies"],
        }
        rows.append(row)
        print(f"[B5] DONE {mode}: {row}", flush=True)

        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)

        run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", "/tmp/bench_b5_silver"], check=False)
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", meta_path, f"/tmp/b5_{mode}.log"], check=False)

    print(f"\n[B5] Complete. Saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
