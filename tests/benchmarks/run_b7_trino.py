"""Benchmark B7: Trino Query Latency (p50/p95/max) & Concurrency (1 -> 5 -> 10)."""

from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.request

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
JVM_CONFIG = os.path.join(PROJECT_DIR, "trino", "etc", "jvm.config")
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b7_trino_concurrency.csv")
TRINO_URL = "http://localhost:8085/v1/statement"

QUERIES = [
    ("lambda_view", "L1_unified_state_summary", """
WITH cutoff AS (
    SELECT COALESCE(MAX(last_batch_cutoff), TIMESTAMP '1970-01-01 00:00:00 UTC') AS last_batch_ts
    FROM cassandra.traffic_accidents.batch_metadata WHERE job_name = 'accidents_batch'
),
batch_part AS (
    SELECT state, state_name, region, total_accidents AS accident_count,
           high_severity_accidents, avg_risk_index * total_accidents AS sum_risk_index
    FROM cassandra.traffic_accidents.batch_state_risk_summary
),
realtime_part AS (
    SELECT r.state, r.state AS state_name, 'Realtime' AS region,
           SUM(r.accident_count) AS accident_count, SUM(r.high_severity_count) AS high_severity_accidents,
           SUM(r.sum_risk_index) AS sum_risk_index
    FROM cassandra.traffic_accidents.rt_state_hotspots r
    CROSS JOIN cutoff c WHERE r.window_start > c.last_batch_ts GROUP BY r.state
)
SELECT state, MAX(state_name) AS state_name, SUM(accident_count) AS unified_accidents,
       SUM(high_severity_accidents) AS unified_high_severity,
       ROUND(SUM(sum_risk_index) / NULLIF(SUM(accident_count), 0), 2) AS avg_risk_index
FROM (SELECT * FROM batch_part UNION ALL SELECT * FROM realtime_part) combined
GROUP BY state ORDER BY unified_accidents DESC
"""),
    ("lambda_view", "L2_unified_hourly_timeline", """
WITH cutoff AS (
    SELECT COALESCE(MAX(max_event_date), DATE '1970-01-01') AS max_batch_date,
           COALESCE(MAX(last_batch_cutoff), TIMESTAMP '1970-01-01 00:00:00 UTC') AS last_batch_ts
    FROM cassandra.traffic_accidents.batch_metadata WHERE job_name = 'accidents_batch'
)
SELECT CAST(b.event_date AS VARCHAR) AS bucket_label, b.event_hour, b.accident_count, b.moving_avg_3h, 'batch' AS source_layer
FROM cassandra.traffic_accidents.batch_hourly_trends b CROSS JOIN cutoff c WHERE b.event_date <= c.max_batch_date
UNION ALL
SELECT CAST(r.window_start AS VARCHAR) AS bucket_label, HOUR(r.window_start) AS event_hour, r.accident_count, CAST(NULL AS DOUBLE) AS moving_avg_3h, 'speed' AS source_layer
FROM cassandra.traffic_accidents.rt_accidents_by_window r CROSS JOIN cutoff c WHERE r.window_start > c.last_batch_ts
ORDER BY bucket_label ASC
"""),
    ("lambda_view", "L3_live_alerts_context", """
SELECT a.alert_date, a.window_start, a.state, s.region,
       a.accident_count AS rt_5m_count, a.avg_severity AS rt_avg_severity,
       s.accidents_per_100k_pop AS historical_rate_per_100k
FROM cassandra.traffic_accidents.rt_anomaly_alerts a
LEFT JOIN cassandra.traffic_accidents.batch_state_risk_summary s ON a.state = s.state
ORDER BY a.window_start DESC
"""),
    ("superset_rt", "S1_rt_accidents_min", "SELECT window_start, SUM(accident_count) FROM rt_accidents_by_window GROUP BY window_start ORDER BY window_start"),
    ("superset_rt", "S4_rt_state_hotspots", "SELECT state, SUM(accident_count), SUM(sum_risk_index)/NULLIF(SUM(accident_count),0) FROM rt_state_hotspots GROUP BY state"),
    ("superset_batch", "S6_batch_state_risk", "SELECT state, MAX(accidents_per_100k_pop) FROM batch_state_risk_summary GROUP BY state ORDER BY 2 DESC"),
    ("superset_batch", "S7_batch_city_hotspots", "SELECT state, city_rank, city, dominant_weather_group, accident_count, avg_risk_index FROM batch_city_hotspots ORDER BY accident_count DESC LIMIT 100"),
    ("superset_batch", "S8_batch_hourly_trends", "SELECT event_hour, AVG(accident_count), AVG(moving_avg_3h) FROM batch_hourly_trends GROUP BY event_hour ORDER BY event_hour"),
    ("superset_batch", "S9_batch_severity_pivot", "SELECT state, SUM(sev_1_count), SUM(sev_2_count), SUM(sev_3_count), SUM(sev_4_count) FROM batch_severity_pivot GROUP BY state ORDER BY SUM(total_count) DESC"),
    ("superset_batch", "S10_batch_road_impact", "SELECT road_feature, present_flag, AVG(high_severity_rate)*100, AVG(avg_duration_min) FROM batch_road_feature_impact GROUP BY road_feature, present_flag"),
    ("superset_batch", "S11_batch_anomalies_top1000", "SELECT event_date, state, city, event_hour, observed_count, baseline_mean, z_score, avg_severity FROM batch_anomaly_events ORDER BY z_score DESC LIMIT 1000"),
    ("superset_ml", "S12_ml_metrics", "SELECT model_name, run_id, trained_at, auc_pr, pos_f1 FROM ml_model_metrics ORDER BY trained_at DESC"),
    ("superset_ml", "S13_ml_feature_imp", "SELECT f.model_name, f.run_id, f.feature_rank, f.feature_name, f.importance FROM ml_feature_importance f INNER JOIN (SELECT model_name, run_id FROM ml_model_metrics ORDER BY trained_at DESC LIMIT 1) lr ON f.model_name = lr.model_name AND f.run_id = lr.run_id"),
]


def pct(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return round(s[f] + (s[c] - s[f]) * (k - f), 2)


def exec_trino(sql: str):
    t0 = time.time()
    req = urllib.request.Request(
        TRINO_URL,
        data=sql.strip().encode("utf-8"),
        headers={
            "X-Trino-User": "trino",
            "X-Trino-Catalog": "cassandra",
            "X-Trino-Schema": "traffic_accidents",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    while "nextUri" in data:
        with urllib.request.urlopen(data["nextUri"], timeout=60) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    elapsed_ms = (time.time() - t0) * 1000.0
    if "error" in data:
        raise RuntimeError(data["error"].get("message", "trino error"))
    return elapsed_ms


def sample_trino_mem_mib() -> float:
    res = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", "lambda-trino"],
        text=True, capture_output=True, check=False,
    )
    m = re.match(r"([\d.]+)\s*(GiB|MiB|KiB|B)", res.stdout.strip())
    if not m:
        return 0.0
    val, unit = float(m.group(1)), m.group(2)
    if unit == "GiB":
        return round(val * 1024.0, 1)
    if unit == "KiB":
        return round(val / 1024.0, 1)
    return round(val, 1)


def set_trino_heap(heap_flag: str):
    with open(JVM_CONFIG, "r", encoding="utf-8") as f:
        content = f.read()
    new_content = re.sub(r"-Xmx\S+", heap_flag, content)
    with open(JVM_CONFIG, "w", encoding="utf-8") as f:
        f.write(new_content)
    subprocess.run(["docker", "restart", "lambda-trino"], check=True, stdout=subprocess.DEVNULL)
    for _ in range(45):
        try:
            exec_trino("SELECT 1")
            time.sleep(2)
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError(f"Trino failed to become ready with {heap_flag}")


def main() -> int:
    orig_jvm = open(JVM_CONFIG, "r", encoding="utf-8").read()
    fieldnames = [
        "heap", "concurrency", "query_group", "query_name",
        "executions", "errors", "error_rate_pct",
        "avg_ms", "p50_ms", "p95_ms", "max_ms", "trino_mem_peak_mib",
    ]
    rows = []

    try:
        for heap in ("-Xmx2G", "-Xmx4G"):
            print(f"\n=== [B7] Testing Trino Heap={heap} ===", flush=True)
            if heap not in open(JVM_CONFIG, "r", encoding="utf-8").read():
                set_trino_heap(heap)
            else:
                exec_trino("SELECT 1")

            # Warmup pass
            for _, _, sql in QUERIES:
                try:
                    exec_trino(sql)
                except Exception:
                    pass

            for conc in (1, 5, 10):
                print(f"[B7] heap={heap} concurrency={conc} (3 rounds x {len(QUERIES)} queries)...", flush=True)
                mem_samples = []
                stop_mem = threading.Event()

                def mem_sampler():
                    while not stop_mem.is_set():
                        mem_samples.append(sample_trino_mem_mib())
                        time.sleep(1.5)

                mt = threading.Thread(target=mem_sampler, daemon=True)
                mt.start()

                metrics = {qn: {"group": grp, "lats": [], "errs": 0} for grp, qn, _ in QUERIES}
                lock = threading.Lock()

                def worker(_wid):
                    for _r in range(3):
                        for grp, qn, sql in QUERIES:
                            try:
                                ms = exec_trino(sql)
                                with lock:
                                    metrics[qn]["lats"].append(ms)
                            except Exception:
                                with lock:
                                    metrics[qn]["errs"] += 1

                with ThreadPoolExecutor(max_workers=conc) as ex:
                    futs = [ex.submit(worker, i) for i in range(conc)]
                    for fu in as_completed(futs):
                        fu.result()

                stop_mem.set()
                mt.join(timeout=5)
                peak_mem = max(mem_samples) if mem_samples else sample_trino_mem_mib()

                all_lats = []
                total_exec = 0
                total_errs = 0
                for grp, qn, _ in QUERIES:
                    lats = metrics[qn]["lats"]
                    errs = metrics[qn]["errs"]
                    ex_cnt = len(lats) + errs
                    total_exec += ex_cnt
                    total_errs += errs
                    all_lats.extend(lats)
                    rows.append({
                        "heap": heap,
                        "concurrency": conc,
                        "query_group": grp,
                        "query_name": qn,
                        "executions": ex_cnt,
                        "errors": errs,
                        "error_rate_pct": round((errs / ex_cnt) * 100.0, 2) if ex_cnt else 0.0,
                        "avg_ms": round(sum(lats) / len(lats), 2) if lats else 0.0,
                        "p50_ms": pct(lats, 50),
                        "p95_ms": pct(lats, 95),
                        "max_ms": round(max(lats), 2) if lats else 0.0,
                        "trino_mem_peak_mib": peak_mem,
                    })

                agg_row = {
                    "heap": heap,
                    "concurrency": conc,
                    "query_group": "ALL_SUMMARY",
                    "query_name": "ALL_13_QUERIES",
                    "executions": total_exec,
                    "errors": total_errs,
                    "error_rate_pct": round((total_errs / total_exec) * 100.0, 2) if total_exec else 0.0,
                    "avg_ms": round(sum(all_lats) / len(all_lats), 2) if all_lats else 0.0,
                    "p50_ms": pct(all_lats, 50),
                    "p95_ms": pct(all_lats, 95),
                    "max_ms": round(max(all_lats), 2) if all_lats else 0.0,
                    "trino_mem_peak_mib": peak_mem,
                }
                rows.append(agg_row)
                print(f"[B7] -> {agg_row}", flush=True)

                with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                    w = csv.DictWriter(f, fieldnames=fieldnames)
                    w.writeheader()
                    w.writerows(rows)
    finally:
        print("\n[B7] Restoring original jvm.config (-Xmx2G) and restarting lambda-trino...", flush=True)
        with open(JVM_CONFIG, "w", encoding="utf-8") as f:
            f.write(orig_jvm)
        subprocess.run(["docker", "restart", "lambda-trino"], check=False, stdout=subprocess.DEVNULL)
        for _ in range(45):
            try:
                exec_trino("SELECT count(*) FROM cassandra.traffic_accidents.batch_state_risk_summary")
                print("[B7] Trino restored and healthy at -Xmx2G.", flush=True)
                break
            except Exception:
                time.sleep(2)

    print(f"[B7] Complete. Saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
