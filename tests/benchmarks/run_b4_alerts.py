"""Orchestrator for B4 Alert Noise Reduction benchmark (10,000 real Kaggle rows)."""

import csv
import datetime
import json
import os
import subprocess
import sys

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b4_alert_noise_comparison.csv")
TEMP_KS = "bench_b4_ks"
TEMP_TOPIC = "bench-b4-alerts"

CREATE_CQL = f"""
DROP KEYSPACE IF EXISTS {TEMP_KS};
CREATE KEYSPACE {TEMP_KS} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 2}};
CREATE TABLE {TEMP_KS}.rt_anomaly_alerts_old (
    alert_date date, window_start timestamp, state text,
    accident_count bigint, avg_severity double,
    PRIMARY KEY ((alert_date), window_start, state)
) WITH CLUSTERING ORDER BY (window_start DESC, state ASC);
CREATE TABLE {TEMP_KS}.rt_anomaly_alerts_v16 (
    alert_date date, window_start timestamp, state text,
    accident_count bigint, avg_severity double,
    PRIMARY KEY ((alert_date), window_start, state)
) WITH CLUSTERING ORDER BY (window_start DESC, state ASC);
"""

PUBLISH_PY = r"""
import csv, datetime, json, sys
sys.path.insert(0, '/workspace/project/producer')
from producer import normalize_row
from kafka import KafkaProducer

topic = sys.argv[1]
csv_path = '/workspace/project/data/full/US_Accidents_March23.csv'
total_target = 10000
base_dt = datetime.datetime(2026, 12, 26, 12, 0, 0)
window_sec = 1800  # 30 minutes simulated stream

p = KafkaProducer(
    bootstrap_servers=['kafka-1:9092', 'kafka-2:9093', 'kafka-3:9094'],
    acks='all', linger_ms=20, compression_type='gzip',
    key_serializer=lambda k: k.encode('utf-8'),
)
sent = 0
sev_counts = {1: 0, 2: 0, 3: 0, 4: 0}
with open(csv_path, 'r', encoding='utf-8') as f:
    reader = csv.DictReader(f)
    for idx, row in enumerate(reader):
        # Sample evenly across file (every 700th row -> ~10,000 rows spanning full dataset)
        if idx % 700 != 0:
            continue
        if sent >= total_target:
            break
        ev_dt = base_dt + datetime.timedelta(seconds=(sent / total_target) * window_sec)
        payload = normalize_row(row, ev_dt.strftime('%Y-%m-%d %H:%M:%S'))
        payload['id'] = f"B4-{sent}"
        sv = payload.get('severity')
        if sv in sev_counts:
            sev_counts[sv] += 1
        key = payload.get('state') or 'CA'
        p.send(topic, key=key, value=json.dumps(payload).encode('utf-8'))
        sent += 1
p.flush(timeout=30)
p.close(timeout=10)
print(json.dumps({'sent': sent, 'sev_counts': sev_counts}))
"""


def run(cmd, check=True, capture=False):
    return subprocess.run(cmd, check=check, text=True, capture_output=capture)


def fetch_table_stats(table: str) -> dict:
    py = f"""
import urllib.request, json
def q(sql):
    req = urllib.request.Request(
        'http://localhost:8085/v1/statement',
        data=sql.encode(),
        headers={{'X-Trino-User': 'trino', 'X-Trino-Catalog': 'cassandra', 'X-Trino-Schema': '{TEMP_KS}'}},
        method='POST'
    )
    d = json.loads(urllib.request.urlopen(req, timeout=30).read().decode())
    while 'nextUri' in d:
        d = json.loads(urllib.request.urlopen(d['nextUri'], timeout=30).read().decode())
    if 'error' in d:
        raise RuntimeError(d['error'])
    return d.get('data', [])

r = q(\"\"\"
SELECT
    COUNT(*) AS total_alerts,
    SUM(CASE WHEN accident_count = 1 THEN 1 ELSE 0 END) AS single_event_noise,
    SUM(CASE WHEN accident_count < 3 THEN 1 ELSE 0 END) AS low_count_lt3,
    ROUND(AVG(CAST(accident_count AS DOUBLE)), 2) AS avg_count,
    ROUND(AVG(avg_severity), 3) AS avg_sev
FROM {TEMP_KS}.{table}
\"\"\")
print(json.dumps(r[0] if r else [0,0,0,0,0]))
"""
    res = run(["python3", "-c", py], capture=True)
    arr = json.loads(res.stdout.strip())
    return {
        "total_alerts": int(arr[0] or 0),
        "single_event_noise": int(arr[1] or 0),
        "low_count_lt3": int(arr[2] or 0),
        "avg_count": float(arr[3] or 0.0),
        "avg_sev": float(arr[4] or 0.0),
    }


def main() -> int:
    try:
        print("[B4] Creating temporary Cassandra keyspace and Kafka topic...", flush=True)
        cql_flat = " ".join(line.strip() for line in CREATE_CQL.splitlines() if line.strip())
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", cql_flat])
        run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", TEMP_TOPIC], check=False)
        run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--create", "--if-not-exists", "--topic", TEMP_TOPIC, "--partitions", "6", "--replication-factor", "2"])
        run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", "/checkpoints/bench_b4"], check=False)

        print("[B4] Publishing 10,000 real Kaggle rows spanning 30-min window...", flush=True)
        pub_res = run([
            "docker", "exec", "lambda-spark-master", "bash", "-c",
            f"PYTHONPATH=/workspace/project/producer:/workspace/project/.spark_pydeps "
            f"python3 /workspace/project/tests/benchmarks/b4_publish.py {TEMP_TOPIC}"
        ], capture=True)
        pub_info = json.loads(pub_res.stdout.strip().splitlines()[-1])
        print(f"[B4] Published: {pub_info}", flush=True)

        print("[B4] Running parallel Structured Streaming comparison job...", flush=True)
        run([
            "docker", "exec", "lambda-spark-master", "bash", "-c",
            f"SPARK_SHUFFLE_PARTITIONS=8 PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps "
            f"/opt/spark/bin/spark-submit --master spark://spark-master:7077 "
            f"--conf spark.cores.max=2 --conf spark.executor.cores=1 --conf spark.executor.memory=1g "
            f"--conf spark.jars.ivy=/tmp/.ivy2-bench "
            f"--conf spark.executorEnv.PYTHONPATH=/workspace/project/spark_jobs:/workspace/project/.spark_pydeps "
            f"--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 "
            f"/workspace/project/tests/benchmarks/b4_alerts_bench_job.py "
            f"--topic {TEMP_TOPIC} --keyspace {TEMP_KS} --checkpoint-root hdfs://hdfs-namenode:9000/checkpoints/bench_b4 "
            f"> /tmp/b4_spark.log 2>&1"
        ])

        old_s = fetch_table_stats("rt_anomaly_alerts_old")
        new_s = fetch_table_stats("rt_anomaly_alerts_v16")
        red_total = round((1.0 - new_s["total_alerts"] / old_s["total_alerts"]) * 100.0, 2) if old_s["total_alerts"] > 0 else 0.0
        red_single = 100.0 if (old_s["single_event_noise"] > 0 and new_s["single_event_noise"] == 0) else (
            round((1.0 - new_s["single_event_noise"] / old_s["single_event_noise"]) * 100.0, 2) if old_s["single_event_noise"] > 0 else 0.0
        )

        fieldnames = [
            "rule_name", "window_spec", "filter_condition", "input_events",
            "total_alerts", "single_event_noise_count", "low_count_lt3_alerts",
            "avg_alert_count", "avg_alert_severity",
            "total_reduction_vs_old_pct", "single_noise_reduction_pct", "notes",
        ]
        rows = [
            {
                "rule_name": "old_v10_v15",
                "window_spec": "5 minutes / slide 1 minute",
                "filter_condition": "(count >= 5) OR (avg_severity >= 3.0)",
                "input_events": pub_info["sent"],
                "total_alerts": old_s["total_alerts"],
                "single_event_noise_count": old_s["single_event_noise"],
                "low_count_lt3_alerts": old_s["low_count_lt3"],
                "avg_alert_count": old_s["avg_count"],
                "avg_alert_severity": old_s["avg_sev"],
                "total_reduction_vs_old_pct": 0.0,
                "single_noise_reduction_pct": 0.0,
                "notes": f"sev_dist={pub_info['sev_counts']}",
            },
            {
                "rule_name": "new_v16",
                "window_spec": "5 minutes / slide 150 seconds",
                "filter_condition": "(count >= 3) AND (avg_severity >= 3.0)",
                "input_events": pub_info["sent"],
                "total_alerts": new_s["total_alerts"],
                "single_event_noise_count": new_s["single_event_noise"],
                "low_count_lt3_alerts": new_s["low_count_lt3"],
                "avg_alert_count": new_s["avg_count"],
                "avg_alert_severity": new_s["avg_sev"],
                "total_reduction_vs_old_pct": red_total,
                "single_noise_reduction_pct": red_single,
                "notes": f"sev_dist={pub_info['sev_counts']}",
            },
        ]
        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
        print(f"[B4] RESULTS:\n  old: {old_s}\n  v16: {new_s}\n  total_reduction={red_total}%, single_noise_reduction={red_single}%", flush=True)
    finally:
        print("[B4] Cleaning up temp keyspace, topic, checkpoints...", flush=True)
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", f"DROP KEYSPACE IF EXISTS {TEMP_KS};"], check=False)
        run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", TEMP_TOPIC], check=False)
        run(["docker", "exec", "lambda-hdfs-namenode", "hdfs", "dfs", "-rm", "-r", "-f", "/checkpoints/bench_b4"], check=False)
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", "/tmp/b4_spark.log"], check=False)

    print(f"[B4] Complete. Saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
