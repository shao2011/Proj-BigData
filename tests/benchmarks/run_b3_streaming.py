"""Orchestrator for B3 Speed Layer Throughput, Latency & State Store benchmark."""

import argparse
import csv
import json
import os
import subprocess
import sys
import time

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b3_streaming_tuning.csv")
TEMP_KS = "bench_speed_ks"

CONFIGS = [
    # (subtest, run_id, rate, trigger_sec, watermark, duration_sec)
    ("B3a_load", "r100_t30_w10m", 100, 30, "10 minutes", 150),
    ("B3a_load_B3b_anchor", "r500_t30_w10m", 500, 30, "10 minutes", 330),
    ("B3a_load", "r1000_t30_w10m", 1000, 30, "10 minutes", 150),
    ("B3a_load", "r2000_t30_w10m", 2000, 30, "10 minutes", 150),
    ("B3b_trigger", "r500_t10_w10m", 500, 10, "10 minutes", 120),
    ("B3b_trigger", "r500_t60_w10m", 500, 60, "10 minutes", 200),
    ("B3b_watermark", "r500_t30_w2m", 500, 30, "2 minutes", 330),
    ("B3b_watermark", "r500_t30_w5m", 500, 30, "5 minutes", 330),
]

CREATE_KS_CQL = f"""
CREATE KEYSPACE IF NOT EXISTS {TEMP_KS}
WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 2}};

USE {TEMP_KS};

CREATE TABLE IF NOT EXISTS rt_accidents_by_window (
    window_date date, window_start timestamp, accident_count bigint,
    avg_severity double, avg_distance_mi double, avg_risk_index double,
    PRIMARY KEY ((window_date), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);

CREATE TABLE IF NOT EXISTS rt_severity_by_window (
    window_date date, window_start timestamp, severity int, accident_count bigint,
    PRIMARY KEY ((window_date), window_start, severity)
) WITH CLUSTERING ORDER BY (window_start DESC, severity ASC);

CREATE TABLE IF NOT EXISTS rt_weather_by_window (
    window_date date, window_start timestamp, weather_group text, weather_condition text,
    accident_count bigint, avg_severity double,
    PRIMARY KEY ((window_date), window_start, weather_group, weather_condition)
) WITH CLUSTERING ORDER BY (window_start DESC, weather_group ASC, weather_condition ASC);

CREATE TABLE IF NOT EXISTS rt_state_hotspots (
    window_date date, window_start timestamp, state text,
    accident_count bigint, high_severity_count bigint, avg_risk_index double, sum_risk_index double,
    PRIMARY KEY ((window_date), window_start, state)
) WITH CLUSTERING ORDER BY (window_start DESC, state ASC);

CREATE TABLE IF NOT EXISTS rt_anomaly_alerts (
    alert_date date, window_start timestamp, state text,
    accident_count bigint, avg_severity double,
    PRIMARY KEY ((alert_date), window_start, state)
) WITH CLUSTERING ORDER BY (window_start DESC, state ASC);
"""


def run(cmd, check=True, capture=False):
    return subprocess.run(cmd, check=check, text=True, capture_output=capture)


def truncate_ks():
    for tbl in (
        "rt_accidents_by_window",
        "rt_severity_by_window",
        "rt_weather_by_window",
        "rt_state_hotspots",
        "rt_anomaly_alerts",
    ):
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", f"TRUNCATE {TEMP_KS}.{tbl};"], check=False)


def main() -> int:
    parser = argparse.ArgumentParser(description="B3 Speed Layer Benchmark Orchestrator")
    parser.add_argument("--resume", action="store_true", help="Skip completed runs with batch_dur_p50_ms > 0")
    args = parser.parse_args()

    rows_by_id = {}
    config_order = [cfg[1] for cfg in CONFIGS]
    fieldnames = [
        "subtest", "run_id", "target_rate_mps", "actual_rate_mps",
        "trigger_sec", "watermark_delay", "duration_sec", "batches_measured",
        "total_input_rows", "avg_input_rows_per_sec", "avg_processed_rows_per_sec",
        "batch_dur_p50_ms", "batch_dur_p95_ms", "batch_dur_max_ms",
        "e2e_latency_p50_s", "e2e_latency_p95_s",
        "state_rows_max", "state_mem_bytes_max", "rows_dropped_watermark", "slo_pass_60s",
    ]

    if args.resume and os.path.isfile(OUT_CSV):
        with open(OUT_CSV, "r", newline="", encoding="utf-8") as f:
            for existing in csv.DictReader(f):
                rid = existing.get("run_id")
                if not rid:
                    continue
                try:
                    if float(existing.get("batch_dur_p50_ms", 0) or 0) > 0:
                        rows_by_id[rid] = existing
                except ValueError:
                    pass
        print(f"[B3] --resume loaded {len(rows_by_id)} completed runs: {list(rows_by_id.keys())}", flush=True)

    try:
        print("[B3] Creating temporary Cassandra keyspace:", TEMP_KS, flush=True)
        cql_flat = " ".join(line.strip() for line in CREATE_KS_CQL.splitlines() if line.strip())
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", cql_flat])

        for subtest, run_id, rate, trigger_sec, watermark, duration_sec in CONFIGS:
            if args.resume and run_id in rows_by_id:
                print(f"[B3] SKIP {run_id} (already complete with batch_dur_p50_ms={rows_by_id[run_id]['batch_dur_p50_ms']})", flush=True)
                continue
            topic = f"bench-speed-{run_id}"
            ckpt = f"hdfs://hdfs-namenode:9000/checkpoints/bench_speed_{run_id}"
            metrics_path = f"/tmp/b3_metrics_{run_id}.json"
            prod_stats_path = f"/tmp/b3_prod_{run_id}.json"

            print(f"\n=== [B3] Running {subtest} | {run_id} (rate={rate}/s, trigger={trigger_sec}s, wm={watermark}, dur={duration_sec}s) ===", flush=True)

            truncate_ks()
            run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", topic], check=False)
            run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--create", "--if-not-exists", "--topic", topic, "--partitions", "6", "--replication-factor", "2"])
            run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", f"/checkpoints/bench_speed_{run_id}"], check=False)
            run(["docker", "exec", "lambda-spark-master", "rm", "-f", metrics_path, prod_stats_path], check=False)

            # Start Spark Streaming benchmark job (runs for duration_sec + 30s warmup buffer)
            spark_cmd = [
                "docker", "exec", "lambda-spark-master", "bash", "-c",
                f"SPARK_SHUFFLE_PARTITIONS=8 PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps "
                f"/opt/spark/bin/spark-submit "
                f"--master spark://spark-master:7077 "
                f"--conf spark.cores.max=2 "
                f"--conf spark.executor.cores=1 "
                f"--conf spark.executor.memory=1g "
                f"--conf spark.jars.ivy=/tmp/.ivy2-bench "
                f"--conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps "
                f"--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 "
                f"/workspace/project/tests/benchmarks/b3_speed_bench_job.py "
                f"--topic {topic} "
                f"--cassandra-keyspace {TEMP_KS} "
                f"--checkpoint-root {ckpt} "
                f"--trigger-seconds {trigger_sec} "
                f"--watermark-delay '{watermark}' "
                f"--duration-sec {duration_sec + 20} "
                f"--metrics-out {metrics_path} "
                f"> /tmp/b3_spark_{run_id}.log 2>&1"
            ]
            spark_proc = subprocess.Popen(spark_cmd)

            # Wait ~18s for SparkSession + Kafka stream startup before sending events
            time.sleep(18)

            # Run paced producer for duration_sec
            prod_cmd = [
                "docker", "exec", "lambda-spark-master", "bash", "-c",
                f"PYTHONPATH=/workspace/project/producer:/workspace/project/.spark_pydeps "
                f"python3 /workspace/project/tests/benchmarks/b3_fast_producer.py "
                f"--topic {topic} --rate {rate} --duration-sec {duration_sec} --stats-out {prod_stats_path}"
            ]
            run(prod_cmd)

            # Wait for Spark benchmark job to finish cleanly
            spark_proc.wait(timeout=120)

            m_res = run(["docker", "exec", "lambda-spark-master", "cat", metrics_path], capture=True, check=False)
            p_res = run(["docker", "exec", "lambda-spark-master", "cat", prod_stats_path], capture=True, check=False)
            if m_res.returncode != 0:
                print(f"[B3] ERROR: metrics missing for {run_id}. Check /tmp/b3_spark_{run_id}.log", flush=True)
                tail = run(["docker", "exec", "lambda-spark-master", "tail", "-n", "40", f"/tmp/b3_spark_{run_id}.log"], capture=True, check=False)
                print(tail.stdout, flush=True)
                raise RuntimeError(f"B3 run {run_id} failed")

            metrics = json.loads(m_res.stdout)
            prod = json.loads(p_res.stdout) if p_res.returncode == 0 else {"actual_rate_mps": 0.0}

            slo_pass = "PASS" if (
                metrics["e2e_latency_p95_s"] <= 60.0
                and metrics["avg_processed_rows_per_sec"] >= 0.9 * max(prod["actual_rate_mps"], 1.0)
            ) else "FAIL"

            row = {
                "subtest": subtest,
                "run_id": run_id,
                "target_rate_mps": rate,
                "actual_rate_mps": prod["actual_rate_mps"],
                "trigger_sec": trigger_sec,
                "watermark_delay": watermark,
                "duration_sec": duration_sec,
                "batches_measured": metrics["batches_measured"],
                "total_input_rows": metrics["total_input_rows"],
                "avg_input_rows_per_sec": metrics["avg_input_rows_per_sec"],
                "avg_processed_rows_per_sec": metrics["avg_processed_rows_per_sec"],
                "batch_dur_p50_ms": metrics["batch_dur_p50_ms"],
                "batch_dur_p95_ms": metrics["batch_dur_p95_ms"],
                "batch_dur_max_ms": metrics["batch_dur_max_ms"],
                "e2e_latency_p50_s": metrics["e2e_latency_p50_s"],
                "e2e_latency_p95_s": metrics["e2e_latency_p95_s"],
                "state_rows_max": metrics["state_rows_max"],
                "state_mem_bytes_max": metrics["state_mem_bytes_max"],
                "rows_dropped_watermark": metrics["rows_dropped_watermark"],
                "slo_pass_60s": slo_pass,
            }
            rows_by_id[run_id] = row
            print(f"[B3] DONE {run_id}: {row}", flush=True)

            # Flush incremental CSV after every run, ordered by CONFIGS
            ordered_rows = [rows_by_id[rid] for rid in config_order if rid in rows_by_id]
            with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=fieldnames)
                w.writeheader()
                w.writerows(ordered_rows)

            # Clean up this run's topic & checkpoint
            run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", topic], check=False)
            run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", f"/checkpoints/bench_speed_{run_id}"], check=False)
            run(["docker", "exec", "lambda-spark-master", "rm", "-f", metrics_path, prod_stats_path, f"/tmp/b3_spark_{run_id}.log"], check=False)

    finally:
        print("\n[B3] Cleaning up temporary keyspace, topics, and checkpoints...", flush=True)
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", f"DROP KEYSPACE IF EXISTS {TEMP_KS};"], check=False)
        for _, run_id, _, _, _, _ in CONFIGS:
            run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", f"bench-speed-{run_id}"], check=False)
            run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", f"/checkpoints/bench_speed_{run_id}"], check=False)

    print(f"\n[B3] Completed all runs. Results saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
