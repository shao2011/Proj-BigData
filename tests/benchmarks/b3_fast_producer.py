"""Fast paced Kafka producer for B3 Speed Layer benchmark (runs inside spark-master)."""

import argparse
import csv
import datetime
import json
import os
import random
import sys
import time

sys.path.insert(0, "/workspace/project/producer")
from producer import normalize_row  # noqa: E402
from kafka import KafkaProducer  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="kafka-1:9092,kafka-2:9093,kafka-3:9094")
    p.add_argument("--topic", required=True)
    p.add_argument("--data-path", default="/workspace/project/data/sample/2022-09-06.csv")
    p.add_argument("--rate", type=int, required=True)
    p.add_argument("--duration-sec", type=int, required=True)
    p.add_argument("--late-ratio", type=float, default=0.05)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--stats-out", required=True)
    args = p.parse_args()

    rng = random.Random(args.seed)
    rows = []
    with open(args.data_path, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rows.append(r)

    # Pre-normalize templates for low CPU overhead at 2000 msg/s
    templates = [normalize_row(r, "2026-01-01 00:00:00") for r in rows]
    n_tpl = len(templates)

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap.split(","),
        acks="all",
        retries=3,
        linger_ms=20,
        batch_size=65536,
        compression_type="gzip",
        key_serializer=lambda k: k.encode("utf-8"),
    )

    slice_sec = 0.05  # 20 slices/sec
    t0 = time.time()
    next_deadline = t0
    sent = 0
    target_total = 0.0
    late_sent = 0

    try:
        while True:
            now = time.time()
            elapsed = now - t0
            if elapsed >= args.duration_sec:
                break
            target_total = elapsed * args.rate + (args.rate * slice_sec)
            now_utc = datetime.datetime.utcnow()
            now_str = now_utc.strftime("%Y-%m-%d %H:%M:%S")
            while sent < target_total:
                tpl = templates[sent % n_tpl]
                payload = dict(tpl)
                payload["id"] = f"B3-{sent}"
                payload["ingested_at"] = now_str
                if rng.random() < args.late_ratio:
                    delay_min = rng.choice([3, 4, 14, 16])
                    payload["event_ts"] = (now_utc - datetime.timedelta(minutes=delay_min)).strftime("%Y-%m-%d %H:%M:%S")
                    late_sent += 1
                else:
                    payload["event_ts"] = now_str
                key = payload.get("state") or "CA"
                producer.send(args.topic, key=key, value=json.dumps(payload).encode("utf-8"))
                sent += 1
            next_deadline += slice_sec
            sleep_for = next_deadline - time.time()
            if sleep_for > 0:
                time.sleep(sleep_for)
    finally:
        producer.flush(timeout=30)
        producer.close(timeout=10)

    total_sec = time.time() - t0
    stats = {
        "topic": args.topic,
        "target_rate_mps": args.rate,
        "actual_rate_mps": round(sent / total_sec, 2) if total_sec > 0 else 0.0,
        "sent": sent,
        "late_sent": late_sent,
        "elapsed_sec": round(total_sec, 2),
    }
    with open(args.stats_out, "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2)
    print(f"[b3_producer] {json.dumps(stats)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
