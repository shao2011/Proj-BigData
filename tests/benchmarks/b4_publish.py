"""Publish 10,000 evenly sampled real Kaggle rows across a 30-min simulated stream for B4."""

import csv
import datetime
import json
import sys

sys.path.insert(0, "/workspace/project/producer")
from producer import normalize_row  # noqa: E402
from kafka import KafkaProducer  # noqa: E402


def main() -> int:
    topic = sys.argv[1]
    csv_path = "/workspace/project/data/full/US_Accidents_March23.csv"
    total_target = 10000
    base_dt = datetime.datetime(2026, 12, 26, 12, 0, 0)
    window_sec = 1800  # 30 minutes simulated stream

    p = KafkaProducer(
        bootstrap_servers=["kafka-1:9092", "kafka-2:9093", "kafka-3:9094"],
        acks="all",
        linger_ms=20,
        compression_type="gzip",
        key_serializer=lambda k: k.encode("utf-8"),
    )
    sent = 0
    sev_counts = {1: 0, 2: 0, 3: 0, 4: 0}
    with open(csv_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for idx, row in enumerate(reader):
            if idx % 700 != 0:
                continue
            if sent >= total_target:
                break
            ev_dt = base_dt + datetime.timedelta(seconds=(sent / total_target) * window_sec)
            payload = normalize_row(row, ev_dt.strftime("%Y-%m-%d %H:%M:%S"))
            payload["id"] = f"B4-{sent}"
            sv = payload.get("severity")
            if sv in sev_counts:
                sev_counts[sv] += 1
            key = payload.get("state") or "CA"
            p.send(topic, key=key, value=json.dumps(payload).encode("utf-8"))
            sent += 1
    p.flush(timeout=30)
    p.close(timeout=10)
    print(json.dumps({"sent": sent, "sev_counts": sev_counts}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
