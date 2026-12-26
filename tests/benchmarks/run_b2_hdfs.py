"""Orchestrator for B2 HDFS Partition Pruning, Predicate Pushdown & Parquet Codec."""

import csv
import json
import os
import subprocess
import sys

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b2_hdfs_pruning_codec.csv")


def run(cmd, check=True, capture=False, timeout=600):
    return subprocess.run(cmd, check=check, text=True, capture_output=capture, timeout=timeout)


def hdfs_du_bytes(path: str) -> int:
    res = run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-du", "-s", path], capture=True, check=False)
    for line in res.stdout.splitlines():
        parts = line.strip().split()
        if parts and parts[0].isdigit():
            return int(parts[0])
    return 0


def parse_input_bytes_mb(app_id: str) -> float:
    py = f"""
import json, os, sys
p = '/tmp/spark-events/{app_id}'
if not os.path.exists(p):
    print(0.0); sys.exit(0)
b = 0
with open(p, 'r') as f:
    for line in f:
        try:
            ev = json.loads(line)
        except Exception:
            continue
        if ev.get('Event') == 'SparkListenerTaskEnd' and ev.get('Task End Reason', {{}}).get('Reason') == 'Success':
            tm = ev.get('Task Metrics', {{}}) or {{}}
            inp = tm.get('Input Metrics', {{}}) or {{}}
            b += int(inp.get('Bytes Read', 0))
print(round(b / (1024**2), 2))
"""
    res = run(["docker", "exec", "lambda-spark-master", "python3", "-c", py], capture=True, check=False)
    try:
        return float(res.stdout.strip())
    except Exception:
        return 0.0


def main() -> int:
    fieldnames = [
        "subtest", "scenario_or_codec", "files_count", "rows", "read_sec", "write_sec",
        "logical_size_mb", "compression_ratio_vs_uncompressed", "space_saving_pct",
        "partition_filters", "pushed_filters", "notes",
    ]
    rows = []

    try:
        # B2a: Partition Pruning & Predicate Pushdown
        print("\n=== [B2a] Partition Pruning & Predicate Pushdown on 7.73M Bronze ===", flush=True)
        out_a = "/tmp/b2_pruning.json"
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_a], check=False)
        run([
            "docker", "exec", "lambda-spark-master", "bash", "-c",
            f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 "
            f"--executor-memory 6g --driver-memory 4g "
            f"/workspace/project/tests/benchmarks/b2_hdfs_bench_job.py --task pruning --out-json {out_a} "
            f"> /tmp/b2_pruning.log 2>&1"
        ])
        pruning_res = json.loads(run(["docker", "exec", "lambda-spark-master", "cat", out_a], capture=True).stdout)
        bronze_bytes = hdfs_du_bytes("/data/accidents/bronze/bulk")
        for r in pruning_res:
            row = {
                "subtest": "B2a_pruning_pushdown",
                "scenario_or_codec": r["scenario"],
                "files_count": r["files_scanned"],
                "rows": r["rows_matched"],
                "read_sec": r["read_sec"],
                "write_sec": "",
                "logical_size_mb": round(bronze_bytes / (1024**2), 2) if r["scenario"] == "full_scan_87m" else "",
                "compression_ratio_vs_uncompressed": "",
                "space_saving_pct": "",
                "partition_filters": r["partition_filters"],
                "pushed_filters": r["pushed_filters"],
                "notes": f"app={r['app_id']}",
            }
            rows.append(row)
            print(f"[B2a] -> {row}", flush=True)
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_a, "/tmp/b2_pruning.log"], check=False)

        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)

        # B2b: Parquet Codec Trade-off on 2022 (~1.76M rows)
        uncomp_bytes = None
        for codec in ("uncompressed", "snappy", "gzip", "zstd"):
            print(f"\n=== [B2b] Parquet Codec={codec} on 2022 (~1.76M rows) ===", flush=True)
            out_b = f"/tmp/b2_codec_{codec}.json"
            hdfs_tmp = f"/tmp/bench_codec_{codec}"
            run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", hdfs_tmp], check=False)
            run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_b], check=False)
            run([
                "docker", "exec", "lambda-spark-master", "bash", "-c",
                f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 "
                f"--executor-memory 6g --driver-memory 4g "
                f"/workspace/project/tests/benchmarks/b2_hdfs_bench_job.py --task codec --codec {codec} --out-json {out_b} "
                f"> /tmp/b2_codec_{codec}.log 2>&1"
            ])
            cr = json.loads(run(["docker", "exec", "lambda-spark-master", "cat", out_b], capture=True).stdout)
            sz_bytes = hdfs_du_bytes(hdfs_tmp)
            if codec == "uncompressed":
                uncomp_bytes = sz_bytes
            ratio = round(uncomp_bytes / sz_bytes, 3) if (uncomp_bytes and sz_bytes > 0) else 1.0
            saving = round((1.0 - sz_bytes / uncomp_bytes) * 100.0, 2) if (uncomp_bytes and uncomp_bytes > 0) else 0.0
            row = {
                "subtest": "B2b_parquet_codec_2022",
                "scenario_or_codec": codec,
                "files_count": cr["files_written"],
                "rows": cr["rows"],
                "read_sec": cr["read_sec"],
                "write_sec": cr["write_sec"],
                "logical_size_mb": round(sz_bytes / (1024**2), 2),
                "compression_ratio_vs_uncompressed": ratio,
                "space_saving_pct": saving,
                "partition_filters": "",
                "pushed_filters": "",
                "notes": f"app={cr['app_id']}",
            }
            rows.append(row)
            print(f"[B2b] -> {row}", flush=True)
            with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=fieldnames)
                w.writeheader()
                w.writerows(rows)
            run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", hdfs_tmp], check=False)
            run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_b, f"/tmp/b2_codec_{codec}.log"], check=False)
    finally:
        for codec in ("uncompressed", "snappy", "gzip", "zstd"):
            run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", f"/tmp/bench_codec_{codec}"], check=False)

    print(f"\n[B2] Complete. Saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
