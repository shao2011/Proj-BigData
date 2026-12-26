"""Orchestrator for B6 Cassandra Tunable Consistency & Replication Factor benchmark."""

import csv
import json
import os
import subprocess
import sys
import time
import urllib.request

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b6_cassandra_consistency.csv")
KS_RF2 = "bench_consistency_rf2"
KS_RF3 = "bench_consistency_rf3"


def run(cmd, check=True, capture=False, timeout=300):
    return subprocess.run(cmd, check=check, text=True, capture_output=capture, timeout=timeout)


def pct(vals, p):
    if not vals:
        return 0.0
    s = sorted(vals)
    k = (len(s) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return round(s[f] + (s[c] - s[f]) * (k - f), 2)


def trino_query(sql: str, catalog="cassandra", schema="traffic_accidents"):
    t0 = time.time()
    req = urllib.request.Request(
        "http://localhost:8085/v1/statement",
        data=sql.encode("utf-8"),
        headers={
            "X-Trino-User": "trino",
            "X-Trino-Catalog": catalog,
            "X-Trino-Schema": schema,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    while "nextUri" in data:
        with urllib.request.urlopen(data["nextUri"], timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    if "error" in data:
        raise RuntimeError(data["error"].get("message", "trino error"))
    return round((time.time() - t0) * 1000.0, 2)


def cql_probe(ks: str, cl: str):
    """Test 20 distinct partition keys with explicit CONSISTENCY level."""
    states = ["CA", "FL", "TX", "VA", "NY", "PA", "NC", "SC", "GA", "IL", "OH", "MI", "MN", "AZ", "CO", "WA", "OR", "TN", "MD", "NJ"]
    w_ok = w_err = r_ok = r_err = 0
    for st in states:
        w_sql = f"CONSISTENCY {cl}; INSERT INTO {ks}.bench_events (event_date, state, city, id, severity, risk_index) VALUES ('2022-09-06', '{st}', 'ProbeCity', 'PROBE-{st}', 2, 30.0);"
        r_sql = f"CONSISTENCY {cl}; SELECT id FROM {ks}.bench_events WHERE event_date = '2022-09-06' AND state = '{st}' LIMIT 1;"
        wr = run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", w_sql], capture=True, check=False)
        if wr.returncode == 0 and "Error" not in wr.stderr and "Unavailable" not in wr.stderr:
            w_ok += 1
        else:
            w_err += 1
        rr = run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", r_sql], capture=True, check=False)
        if rr.returncode == 0 and "Error" not in rr.stderr and "Unavailable" not in rr.stderr:
            r_ok += 1
        else:
            r_err += 1
    return w_ok, w_err, r_ok, r_err


def wait_cassandra_un(expected_un: int, timeout_sec: int = 120):
    t0 = time.time()
    while time.time() - t0 < timeout_sec:
        res = run(["docker", "exec", "lambda-cassandra-1", "nodetool", "status"], capture=True, check=False)
        un = sum(1 for ln in res.stdout.splitlines() if ln.startswith("UN "))
        if un >= expected_un:
            return un
        time.sleep(2)
    return 0


def run_spark_write(ks: str, cl: str, limit_rows: int) -> dict:
    out_json = f"/tmp/b6_{ks}_{cl}.json"
    run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_json], check=False)
    cmd = [
        "docker", "exec", "lambda-spark-master", "bash", "-c",
        f"/opt/spark/bin/spark-submit "
        f"--master spark://spark-master:7077 "
        f"--executor-memory 4g --driver-memory 2g "
        f"--conf spark.jars.ivy=/tmp/.ivy2-bench "
        f"--packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.0 "
        f"/workspace/project/tests/benchmarks/b6_cassandra_write_job.py "
        f"--keyspace {ks} --consistency {cl} --limit-rows {limit_rows} --out-json {out_json} "
        f"> /tmp/b6_spark.log 2>&1"
    ]
    run(cmd, check=False)
    res = run(["docker", "exec", "lambda-spark-master", "cat", out_json], capture=True, check=False)
    run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_json], check=False)
    if res.returncode == 0:
        return json.loads(res.stdout)
    return {"write_ok": False, "write_sec": 0.0, "rows_per_sec": 0.0, "write_err": "no_output"}


def create_keyspaces():
    for ks, rf in ((KS_RF2, 2), (KS_RF3, 3)):
        cql = " ".join(line.strip() for line in f"""
        DROP KEYSPACE IF EXISTS {ks};
        CREATE KEYSPACE {ks} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': {rf}}};
        CREATE TABLE {ks}.bench_events (
            event_date date,
            state text,
            city text,
            id text,
            severity int,
            risk_index double,
            PRIMARY KEY ((event_date, state), id)
        );
        """.splitlines() if line.strip())
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", cql])


def main() -> int:
    fieldnames = [
        "cluster_state", "nodes_up", "rf", "consistency_level", "r_plus_w_gt_n",
        "spark_rows", "spark_write_ok", "spark_write_sec", "spark_rows_per_sec",
        "trino_read_ok", "trino_read_p50_ms", "trino_read_p95_ms",
        "cql_write_ok_20", "cql_write_err_20", "cql_read_ok_20", "cql_read_err_20",
        "notes",
    ]
    rows = []

    un = wait_cassandra_un(3, timeout_sec=30)
    if un < 3:
        raise RuntimeError(f"Expected 3 UN Cassandra nodes, got {un}")

    try:
        print("[B6] Creating temporary keyspaces bench_consistency_rf2 & rf3...", flush=True)
        create_keyspaces()
        time.sleep(3)

        # Phase 1: Healthy 3/3 nodes
        for ks, rf in ((KS_RF2, 2), (KS_RF3, 3)):
            for cl in ("LOCAL_ONE", "LOCAL_QUORUM"):
                print(f"\n[B6] Phase 1 (3/3 UN): RF={rf}, CL={cl}", flush=True)
                run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", f"TRUNCATE {ks}.bench_events;"])
                sp = run_spark_write(ks, cl, 500000)
                time.sleep(2)
                t_lats = []
                t_ok = 0
                for _ in range(10):
                    try:
                        ms = trino_query(f"SELECT COUNT(*) FROM cassandra.{ks}.bench_events WHERE event_date = DATE '2022-09-06' AND state = 'CA'")
                        t_lats.append(ms)
                        t_ok += 1
                    except Exception:
                        pass
                w_ok, w_err, r_ok, r_err = cql_probe(ks, cl)
                rwn = "YES" if (cl == "LOCAL_QUORUM") else "NO"
                row = {
                    "cluster_state": "3_of_3_UP",
                    "nodes_up": 3,
                    "rf": rf,
                    "consistency_level": cl,
                    "r_plus_w_gt_n": rwn,
                    "spark_rows": 500000,
                    "spark_write_ok": sp["write_ok"],
                    "spark_write_sec": sp["write_sec"],
                    "spark_rows_per_sec": sp["rows_per_sec"],
                    "trino_read_ok": f"{t_ok}/10",
                    "trino_read_p50_ms": pct(t_lats, 50),
                    "trino_read_p95_ms": pct(t_lats, 95),
                    "cql_write_ok_20": w_ok,
                    "cql_write_err_20": w_err,
                    "cql_read_ok_20": r_ok,
                    "cql_read_err_20": r_err,
                    "notes": sp.get("write_err", "")[:80],
                }
                rows.append(row)
                print(f"[B6] -> {row}", flush=True)
                with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                    w = csv.DictWriter(f, fieldnames=fieldnames)
                    w.writeheader()
                    w.writerows(rows)

        # Phase 2: 1/3 node down (stop lambda-cassandra-2)
        try:
            print("\n[B6] Phase 2: Stopping lambda-cassandra-2...", flush=True)
            run(["docker", "stop", "lambda-cassandra-2"])
            # Wait until gossip marks node 2 DN
            for _ in range(20):
                st = run(["docker", "exec", "lambda-cassandra-1", "nodetool", "status"], capture=True, check=False)
                if "DN " in st.stdout:
                    break
                time.sleep(2)
            time.sleep(3)

            for ks, rf in ((KS_RF2, 2), (KS_RF3, 3)):
                for cl in ("LOCAL_ONE", "LOCAL_QUORUM"):
                    print(f"\n[B6] Phase 2 (2/3 UN, 1 DN): RF={rf}, CL={cl}", flush=True)
                    w_ok, w_err, r_ok, r_err = cql_probe(ks, cl)
                    sp = run_spark_write(ks, cl, 50000)
                    t_lats = []
                    t_ok = 0
                    for _ in range(5):
                        try:
                            ms = trino_query(f"SELECT COUNT(*) FROM cassandra.{ks}.bench_events WHERE event_date = DATE '2022-09-06' AND state = 'CA'")
                            t_lats.append(ms)
                            t_ok += 1
                        except Exception:
                            pass
                    rwn = "YES" if (cl == "LOCAL_QUORUM") else "NO"
                    row = {
                        "cluster_state": "2_of_3_UP_node2_DN",
                        "nodes_up": 2,
                        "rf": rf,
                        "consistency_level": cl,
                        "r_plus_w_gt_n": rwn,
                        "spark_rows": 50000,
                        "spark_write_ok": sp["write_ok"],
                        "spark_write_sec": sp["write_sec"],
                        "spark_rows_per_sec": sp["rows_per_sec"],
                        "trino_read_ok": f"{t_ok}/5",
                        "trino_read_p50_ms": pct(t_lats, 50),
                        "trino_read_p95_ms": pct(t_lats, 95),
                        "cql_write_ok_20": w_ok,
                        "cql_write_err_20": w_err,
                        "cql_read_ok_20": r_ok,
                        "cql_read_err_20": r_err,
                        "notes": sp.get("write_err", "")[:80],
                    }
                    rows.append(row)
                    print(f"[B6] -> {row}", flush=True)
                    with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
                        w = csv.DictWriter(f, fieldnames=fieldnames)
                        w.writeheader()
                        w.writerows(rows)
        finally:
            print("\n[B6] Restarting lambda-cassandra-2 and waiting for 3 x UN...", flush=True)
            run(["docker", "start", "lambda-cassandra-2"], check=False)
            un_after = wait_cassandra_un(3, timeout_sec=120)
            print(f"[B6] Cassandra nodes UN after recovery: {un_after}/3", flush=True)
    finally:
        print("[B6] Dropping temporary keyspaces...", flush=True)
        run(["docker", "exec", "lambda-cassandra-1", "cqlsh", "-e", f"DROP KEYSPACE IF EXISTS {KS_RF2}; DROP KEYSPACE IF EXISTS {KS_RF3};"], check=False)

    print(f"\n[B6] Complete. Saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
