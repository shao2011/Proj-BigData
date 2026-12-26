"""Benchmark B1: Kafka Partitions, Compression & CAP/ISR Failover.

B1a: Sweep partitions (3, 6, 12) x compression_type (none, gzip, snappy) using
     native kafka-producer-perf-test inside lambda-kafka-1 with real canonical
     25-field JSON payloads from 2022-09-06.csv.
B1b: Stop lambda-kafka-2 mid-stream and compare RF=2/min.isr=2 vs RF=3/min.isr=2.
"""

import csv
import datetime
import json
import os
import subprocess
import sys
import time

PROJECT_DIR = "/home4/haons/Proj-BigDataStorProc/project"
OUT_CSV = os.path.join(PROJECT_DIR, "docs", "benchmarks", "b1_kafka_tuning.csv")
SAMPLE_CSV = os.path.join(PROJECT_DIR, "data", "sample", "2022-09-06.csv")
LOCAL_PAYLOAD_FILE = "/tmp/b1_payloads.txt"
BROKER_LIST = "kafka-1:9092,kafka-2:9093,kafka-3:9094"

sys.path.insert(0, os.path.join(PROJECT_DIR, "producer"))
from producer import normalize_row  # noqa: E402


def run(cmd, check=True, capture=False, timeout=180):
    return subprocess.run(cmd, check=check, text=True, capture_output=capture, timeout=timeout)


def build_payload_file():
    now_str = datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    lines = []
    with open(SAMPLE_CSV, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            p = normalize_row(r, now_str)
            lines.append(json.dumps(p))
    with open(LOCAL_PAYLOAD_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    avg_bytes = sum(len(x.encode("utf-8")) for x in lines) / len(lines)
    run(["docker", "cp", LOCAL_PAYLOAD_FILE, "lambda-kafka-1:/tmp/b1_payloads.txt"])
    print(f"[B1] Prepared {len(lines)} real JSON payloads (avg {avg_bytes:.1f} B/msg)", flush=True)
    return avg_bytes


def parse_perf_output(text: str):
    # Summary line is the last non-empty line containing 'records sent'
    summary = ""
    for line in text.splitlines():
        if "records sent" in line and "records/sec" in line:
            summary = line.strip()
    if not summary:
        return {}
    import re
    m = re.search(
        r"(\d+)\s+records sent,\s+([\d.]+)\s+records/sec\s+\(([\d.]+)\s+MB/sec\),\s+([\d.]+)\s+ms avg latency,\s+([\d.]+)\s+ms max latency,\s+(\d+)\s+ms 50th,\s+(\d+)\s+ms 95th",
        summary,
    )
    if not m:
        return {"raw": summary}
    return {
        "records_sent": int(m.group(1)),
        "msg_per_sec": float(m.group(2)),
        "mb_per_sec": float(m.group(3)),
        "avg_lat_ms": float(m.group(4)),
        "max_lat_ms": float(m.group(5)),
        "p50_lat_ms": int(m.group(6)),
        "p95_lat_ms": int(m.group(7)),
    }


def get_topic_log_bytes(topic: str) -> int:
    res = run(
        [
            "docker", "exec", "lambda-kafka-1", "kafka-log-dirs",
            "--bootstrap-server", BROKER_LIST, "--describe", "--topic-list", topic,
        ],
        capture=True,
        check=False,
    )
    total = 0
    for line in res.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            data = json.loads(line)
            for b in data.get("brokers", []):
                for ld in b.get("logDirs", []):
                    for p in ld.get("partitions", []):
                        total += int(p.get("size", 0))
    return total


def wait_isr_full(topic: str, rf: int, timeout_sec: int = 90) -> float:
    t0 = time.time()
    while time.time() - t0 < timeout_sec:
        res = run(
            [
                "docker", "exec", "lambda-kafka-1", "kafka-topics",
                "--bootstrap-server", "kafka-1:9092", "--describe", "--topic", topic,
            ],
            capture=True,
            check=False,
        )
        ok_parts = 0
        total_parts = 0
        for line in res.stdout.splitlines():
            if "Isr:" in line:
                total_parts += 1
                isr_part = line.split("Isr:")[1].strip().split()[0]
                if len([x for x in isr_part.split(",") if x]) >= rf:
                    ok_parts += 1
        if total_parts >= 6 and ok_parts == total_parts:
            return round(time.time() - t0, 2)
        time.sleep(2)
    return round(time.time() - t0, 2)


CAP_PRODUCER_PY = r"""
import json, sys, time
from kafka import KafkaProducer
topic = sys.argv[1]
out_path = sys.argv[2]
stop_flag = sys.argv[3]
p = KafkaProducer(
    bootstrap_servers=["kafka-1:9092", "kafka-2:9093", "kafka-3:9094"],
    acks="all",
    linger_ms=20,
    compression_type="gzip",
    retries=1,
    request_timeout_ms=3000,
    max_block_ms=4000,
)
import os
i = 0
log = []
while not os.path.exists(stop_flag):
    ts = time.time()
    msg = json.dumps({"id": f"CAP-{i}", "ts": ts}).encode("utf-8")
    try:
        fut = p.send(topic, key=b"CA", value=msg)
        fut.get(timeout=4.0)
        log.append({"i": i, "ts": ts, "ok": True})
    except Exception as e:
        log.append({"i": i, "ts": ts, "ok": False, "err": type(e).__name__})
    i += 1
    time.sleep(0.05)
p.close(timeout=5)
with open(out_path, "w") as f:
    json.dump(log, f)
"""


def run_b1a(avg_bytes: float):
    results = []
    num_records = 60000
    for parts in (3, 6, 12):
        none_logical_bytes = None
        for codec in ("none", "gzip", "snappy"):
            topic = f"bench-raw-p{parts}-{codec}"
            print(f"[B1a] Testing partitions={parts}, codec={codec} ({num_records} msgs)...", flush=True)
            run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", topic], check=False)
            run([
                "docker", "exec", "lambda-kafka-1", "kafka-topics",
                "--bootstrap-server", "kafka-1:9092", "--create", "--if-not-exists",
                "--topic", topic, "--partitions", str(parts), "--replication-factor", "2",
                "--config", "min.insync.replicas=2",
            ])
            time.sleep(1.5)
            perf = run([
                "docker", "exec", "lambda-kafka-1", "kafka-producer-perf-test",
                "--topic", topic,
                "--num-records", str(num_records),
                "--throughput", "-1",
                "--payload-file", "/tmp/b1_payloads.txt",
                "--producer-props",
                f"bootstrap.servers={BROKER_LIST}",
                "acks=all",
                "linger.ms=20",
                f"compression.type={codec}",
                "batch.size=32768",
            ], capture=True)
            parsed = parse_perf_output(perf.stdout)
            time.sleep(1.5)
            total_disk_bytes = get_topic_log_bytes(topic)
            logical_bytes = total_disk_bytes / 2.0  # RF=2
            if codec == "none":
                none_logical_bytes = logical_bytes
            ratio = round(none_logical_bytes / logical_bytes, 3) if (none_logical_bytes and logical_bytes > 0) else 1.0
            saving_pct = round((1.0 - logical_bytes / none_logical_bytes) * 100.0, 2) if (none_logical_bytes and none_logical_bytes > 0) else 0.0

            row = {
                "subtest": "B1a_throughput",
                "partitions": parts,
                "codec": codec,
                "rf": 2,
                "min_isr": 2,
                "records_sent": parsed.get("records_sent", num_records),
                "msg_per_sec": parsed.get("msg_per_sec", 0.0),
                "mb_per_sec": parsed.get("mb_per_sec", 0.0),
                "avg_lat_ms": parsed.get("avg_lat_ms", 0.0),
                "p95_lat_ms": parsed.get("p95_lat_ms", 0),
                "logical_disk_mb": round(logical_bytes / (1024 * 1024), 3),
                "compression_ratio_vs_none": ratio,
                "space_saving_pct": saving_pct,
                "outage_read_status": "",
                "outage_write_status": "",
                "outage_write_ok": "",
                "outage_write_err": "",
                "rto_sec": "",
                "rpo_status": "",
                "notes": f"avg_payload={avg_bytes:.1f}B",
            }
            results.append(row)
            print(f"[B1a] -> {row}", flush=True)
            run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", topic], check=False)
    return results


def run_b1b():
    results = []
    run(["docker", "exec", "lambda-spark-master", "bash", "-c", "cat > /tmp/b1_cap_prod.py << 'EOF'\n" + CAP_PRODUCER_PY + "\nEOF"])
    for rf in (2, 3):
        topic = f"bench-cap-rf{rf}"
        out_json = f"/tmp/b1_cap_{rf}.json"
        stop_flag = f"/tmp/b1_cap_{rf}.stop"
        print(f"\n[B1b] CAP Failover test: {topic} (RF={rf}, min.isr=2)...", flush=True)
        run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", topic], check=False)
        run([
            "docker", "exec", "lambda-kafka-1", "kafka-topics",
            "--bootstrap-server", "kafka-1:9092", "--create", "--if-not-exists",
            "--topic", topic, "--partitions", "6", "--replication-factor", str(rf),
            "--config", "min.insync.replicas=2",
        ])
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_json, stop_flag], check=False)
        time.sleep(2)

        prod_proc = subprocess.Popen([
            "docker", "exec", "lambda-spark-master", "bash", "-c",
            f"PYTHONPATH=/workspace/project/.spark_pydeps python3 /tmp/b1_cap_prod.py {topic} {out_json} {stop_flag}"
        ])
        time.sleep(6)

        t_stop = None
        t_start_broker = None
        rto = 0.0
        read_during_cnt = 0
        try:
            t_stop = time.time()
            print(f"[B1b] Stopping lambda-kafka-2...", flush=True)
            run(["docker", "stop", "lambda-kafka-2"])
            time.sleep(2)
            # Consumer read probe during outage
            cons = run([
                "docker", "exec", "lambda-kafka-1", "kafka-console-consumer",
                "--bootstrap-server", "kafka-1:9092", "--topic", topic,
                "--from-beginning", "--max-messages", "10", "--timeout-ms", "10000",
            ], capture=True, check=False)
            read_during_cnt = len([ln for ln in cons.stdout.splitlines() if "CAP-" in ln])
            time.sleep(6)
            t_start_broker = time.time()
        finally:
            print(f"[B1b] Restarting lambda-kafka-2...", flush=True)
            run(["docker", "start", "lambda-kafka-2"], check=False)
            rto = wait_isr_full(topic, rf, timeout_sec=90)

        time.sleep(6)
        run(["docker", "exec", "lambda-spark-master", "touch", stop_flag], check=False)
        prod_proc.wait(timeout=30)

        log_res = run(["docker", "exec", "lambda-spark-master", "cat", out_json], capture=True, check=False)
        events = json.loads(log_res.stdout) if log_res.returncode == 0 else []
        outage_events = [e for e in events if (t_stop + 1.0) <= e["ts"] <= (t_start_broker - 0.5)]
        outage_ok = sum(1 for e in outage_events if e["ok"])
        outage_err = sum(1 for e in outage_events if not e["ok"])
        total_ok = sum(1 for e in events if e["ok"])

        # Verify committed messages count via GetOffsetShell / console-consumer count
        cons_all = run([
            "docker", "exec", "lambda-kafka-1", "kafka-run-class", "kafka.tools.GetOffsetShell",
            "--broker-list", BROKER_LIST, "--topic", topic, "--time", "-1",
        ], capture=True, check=False)
        committed_total = sum(int(ln.split(":")[-1]) for ln in cons_all.stdout.splitlines() if ":" in ln)

        outage_read_status = "OK" if read_during_cnt >= 10 else f"PARTIAL({read_during_cnt})"
        if outage_ok > 0 and outage_err == 0:
            outage_write_status = "WRITE_OK"
        elif outage_ok == 0 and outage_err > 0:
            outage_write_status = "WRITE_PAUSED_CP"
        else:
            outage_write_status = f"MIXED(ok={outage_ok},err={outage_err})"

        rpo_status = f"RPO=0 ({committed_total}/{total_ok} acked)" if committed_total >= total_ok else f"LOSS({committed_total}/{total_ok})"
        row = {
            "subtest": "B1b_cap_failover",
            "partitions": 6,
            "codec": "gzip",
            "rf": rf,
            "min_isr": 2,
            "records_sent": total_ok,
            "msg_per_sec": "",
            "mb_per_sec": "",
            "avg_lat_ms": "",
            "p95_lat_ms": "",
            "logical_disk_mb": "",
            "compression_ratio_vs_none": "",
            "space_saving_pct": "",
            "outage_read_status": outage_read_status,
            "outage_write_status": outage_write_status,
            "outage_write_ok": outage_ok,
            "outage_write_err": outage_err,
            "rto_sec": rto,
            "rpo_status": rpo_status,
            "notes": f"outage_window_msgs={len(outage_events)}",
        }
        results.append(row)
        print(f"[B1b] -> {row}", flush=True)
        run(["docker", "exec", "lambda-kafka-1", "kafka-topics", "--bootstrap-server", "kafka-1:9092", "--delete", "--if-exists", "--topic", topic], check=False)
        run(["docker", "exec", "lambda-spark-master", "rm", "-f", out_json, stop_flag], check=False)
    run(["docker", "exec", "lambda-spark-master", "rm", "-f", "/tmp/b1_cap_prod.py"], check=False)
    return results


def main() -> int:
    fieldnames = [
        "subtest", "partitions", "codec", "rf", "min_isr",
        "records_sent", "msg_per_sec", "mb_per_sec", "avg_lat_ms", "p95_lat_ms",
        "logical_disk_mb", "compression_ratio_vs_none", "space_saving_pct",
        "outage_read_status", "outage_write_status", "outage_write_ok", "outage_write_err",
        "rto_sec", "rpo_status", "notes",
    ]
    try:
        avg_bytes = build_payload_file()
        rows = run_b1a(avg_bytes)
        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
        rows.extend(run_b1b())
        with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
    finally:
        run(["docker", "exec", "lambda-kafka-1", "rm", "-f", "/tmp/b1_payloads.txt"], check=False)
        if os.path.exists(LOCAL_PAYLOAD_FILE):
            os.remove(LOCAL_PAYLOAD_FILE)
    print(f"\n[B1] Complete. Saved to {OUT_CSV}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
