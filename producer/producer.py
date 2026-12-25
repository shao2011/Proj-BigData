"""Kafka producer for US Traffic Accidents stream.

Reads the 46-column Kaggle US Traffic Accidents CSV (or amplified dataset),
normalizes each row to the canonical 25-column JSON schema, optionally
injects late events, duplicate keys, and corrupt payloads for testing
watermarking, deduplication, and Dead-Letter Queue (DLQ) handling, and
publishes reliably to Kafka.
"""

import argparse
import csv
import datetime
import json
import math
import os
import random
import signal
import sys
import time
from typing import Any, Dict, List, Optional

DEFAULT_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
DEFAULT_TOPIC = os.environ.get("KAFKA_TOPIC", "traffic-accidents-raw")
DEFAULT_DLQ_TOPIC = os.environ.get("KAFKA_DLQ_TOPIC", "traffic-accidents-dlq")
DEFAULT_DATA_PATH = os.environ.get(
    "DATA_PATH",
    os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "data", "sample", "2022-09-06.csv")
    ),
)

_RUNNING = True


def _handle_signal(signum, frame):
    global _RUNNING
    _RUNNING = False


def _clean_str(val: Any) -> Optional[str]:
    if val is None:
        return None
    text = str(val).strip()
    if not text or text.lower() in ("nan", "none", "null"):
        return None
    return text


def _clean_float(val: Any) -> Optional[float]:
    text = _clean_str(val)
    if text is None:
        return None
    try:
        num = float(text)
        if math.isnan(num) or math.isinf(num):
            return None
        return num
    except ValueError:
        return None


def _clean_int(val: Any) -> Optional[int]:
    num = _clean_float(val)
    if num is None:
        return None
    return int(round(num))


def _clean_bool(val: Any) -> bool:
    text = _clean_str(val)
    if text is None:
        return False
    return text.lower() in ("true", "1", "yes", "t", "y")


def normalize_row(row: Dict[str, Any], event_ts_iso: str) -> Dict[str, Any]:
    """Map raw 46-column CSV dict to the canonical 25-column JSON payload."""
    return {
        "id": _clean_str(row.get("ID")),
        "source": _clean_str(row.get("Source")),
        "severity": _clean_int(row.get("Severity")),
        "start_time": _clean_str(row.get("Start_Time")),
        "end_time": _clean_str(row.get("End_Time")),
        "start_lat": _clean_float(row.get("Start_Lat")),
        "start_lng": _clean_float(row.get("Start_Lng")),
        "distance_mi": _clean_float(row.get("Distance(mi)")),
        "street": _clean_str(row.get("Street")),
        "city": _clean_str(row.get("City")),
        "county": _clean_str(row.get("County")),
        "state": _clean_str(row.get("State")),
        "zipcode": _clean_str(row.get("Zipcode")),
        "timezone": _clean_str(row.get("Timezone")),
        "temperature_f": _clean_float(row.get("Temperature(F)")),
        "humidity_pct": _clean_float(row.get("Humidity(%)")),
        "pressure_in": _clean_float(row.get("Pressure(in)")),
        "visibility_mi": _clean_float(row.get("Visibility(mi)")),
        "wind_speed_mph": _clean_float(row.get("Wind_Speed(mph)")),
        "precipitation_in": _clean_float(row.get("Precipitation(in)")),
        "weather_condition": _clean_str(row.get("Weather_Condition")) or "Unknown",
        "junction": _clean_bool(row.get("Junction")),
        "traffic_signal": _clean_bool(row.get("Traffic_Signal")),
        "crossing": _clean_bool(row.get("Crossing")),
        "sunrise_sunset": _clean_str(row.get("Sunrise_Sunset")) or "Unknown",
        "event_ts": event_ts_iso,
        "ingested_at": datetime.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
    }


def ensure_topics(bootstrap_servers: List[str], topic: str, dlq_topic: str) -> None:
    """Create Kafka topics if they do not exist yet."""
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id="accidents-admin")
    try:
        existing = set(admin.list_topics())
        to_create = []
        if topic not in existing:
            to_create.append(NewTopic(name=topic, num_partitions=6, replication_factor=2))
        if dlq_topic and dlq_topic not in existing:
            to_create.append(NewTopic(name=dlq_topic, num_partitions=3, replication_factor=2))
        if to_create:
            try:
                admin.create_topics(new_topics=to_create, validate_only=False)
                print(f"[producer] Created topics: {[t.name for t in to_create]}")
            except TopicAlreadyExistsError:
                pass
    except Exception as exc:
        print(f"[producer] Warning: could not verify/create topics: {exc}")
    finally:
        admin.close()


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="US Traffic Accidents Kafka Producer")
    parser.add_argument("--bootstrap-servers", default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--dlq-topic", default=DEFAULT_DLQ_TOPIC)
    parser.add_argument("--data-path", default=DEFAULT_DATA_PATH)
    parser.add_argument("--rate", type=float, default=10.0, help="Events per second (0 = unlimited)")
    parser.add_argument("--max-rows", type=int, default=0, help="Max rows to send (0 = all)")
    parser.add_argument("--late-ratio", type=float, default=0.05, help="Fraction of late events")
    parser.add_argument("--dup-ratio", type=float, default=0.03, help="Fraction of duplicate events")
    parser.add_argument("--corrupt-ratio", type=float, default=0.01, help="Fraction of corrupt payloads")
    parser.add_argument("--loop", action="store_true", help="Continuously loop dataset")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--skip-topic-init", action="store_true")
    return parser.parse_args(argv)


def main() -> int:
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    args = parse_args()
    rng = random.Random(args.seed)
    brokers = [b.strip() for b in args.bootstrap_servers.split(",") if b.strip()]

    if not os.path.isfile(args.data_path):
        print(f"[producer] Error: dataset not found at {args.data_path}", file=sys.stderr)
        return 1

    if not args.skip_topic_init:
        ensure_topics(brokers, args.topic, args.dlq_topic)

    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=brokers,
        acks="all",
        retries=5,
        linger_ms=20,
        compression_type="gzip",
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
    )

    sent_count = 0
    late_count = 0
    dup_count = 0
    corrupt_count = 0
    recent_payloads: List[Dict[str, Any]] = []
    interval = (1.0 / args.rate) if args.rate > 0 else 0.0
    cycle = 0

    print(
        f"[producer] Streaming from {args.data_path} -> {args.topic} "
        f"(brokers={brokers}, rate={args.rate}/s)"
    )

    try:
        while _RUNNING:
            cycle += 1
            with open(args.data_path, mode="r", encoding="utf-8") as handle:
                reader = csv.DictReader(handle)
                for row in reader:
                    if not _RUNNING:
                        break
                    if args.max_rows > 0 and sent_count >= args.max_rows:
                        break

                    now_utc = datetime.datetime.utcnow()
                    is_late = rng.random() < args.late_ratio
                    if is_late:
                        # Mix within-watermark (2-5m) and beyond-watermark (12-18m) late events
                        delay_minutes = rng.choice([3, 4, 14, 16])
                        event_dt = now_utc - datetime.timedelta(minutes=delay_minutes)
                        late_count += 1
                    else:
                        event_dt = now_utc

                    payload = normalize_row(row, event_dt.strftime("%Y-%m-%d %H:%M:%S"))
                    if cycle > 1 and payload.get("id"):
                        payload["id"] = f"{payload['id']}-c{cycle}"

                    if rng.random() < args.corrupt_ratio:
                        # Send malformed JSON to exercise Spark DLQ routing
                        corrupt_bytes = b'{"id": "CORRUPT", "severity": "bad_type"'
                        producer.send(args.topic, key=payload.get("state") or "XX", value=corrupt_bytes)
                        corrupt_count += 1
                    else:
                        encoded = json.dumps(payload).encode("utf-8")
                        key = payload.get("state") or payload.get("id") or "UNKNOWN"
                        producer.send(args.topic, key=key, value=encoded)
                        recent_payloads.append(payload)
                        if len(recent_payloads) > 100:
                            recent_payloads.pop(0)

                        if recent_payloads and rng.random() < args.dup_ratio:
                            dup_payload = dict(rng.choice(recent_payloads))
                            dup_encoded = json.dumps(dup_payload).encode("utf-8")
                            dup_key = dup_payload.get("state") or dup_payload.get("id") or "UNKNOWN"
                            producer.send(args.topic, key=dup_key, value=dup_encoded)
                            dup_count += 1
                            sent_count += 1

                    sent_count += 1
                    if sent_count % 100 == 0:
                        producer.flush()
                        print(
                            f"[producer] sent={sent_count} late={late_count} "
                            f"dups={dup_count} corrupt={corrupt_count}"
                        )

                    if interval > 0:
                        time.sleep(interval)

            if not args.loop or (args.max_rows > 0 and sent_count >= args.max_rows):
                break
    finally:
        producer.flush()
        producer.close()
        print(
            f"[producer] Finished. total_sent={sent_count}, late={late_count}, "
            f"dups={dup_count}, corrupt={corrupt_count}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
