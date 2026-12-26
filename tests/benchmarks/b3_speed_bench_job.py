"""Standalone B3 Speed Layer benchmark job (clones speed_layer.py 5 queries).

Writes to an isolated Cassandra keyspace and HDFS checkpoint directory, records
per-batch Spark Structured Streaming progress metrics (inputRowsPerSecond,
processedRowsPerSecond, batchDuration, stateOperators) and end-to-end latency
(wall-clock Cassandra write completion minus max non-late ingested_at).
"""

import argparse
import datetime
import json
import os
import sys
import time
from typing import Any, Dict, List

_SPARK_JOBS_ROOT = "/workspace/project/spark_jobs"
if _SPARK_JOBS_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_ROOT)

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.schemas import KAFKA_ACCIDENT_SCHEMA
from common.transformations import (
    clean_and_enrich_df,
    create_spark_session,
    write_df_to_cassandra,
)


def parse_args():
    p = argparse.ArgumentParser(description="B3 Speed Layer Benchmark Job")
    p.add_argument("--kafka-bootstrap", default="kafka-1:9092,kafka-2:9093,kafka-3:9094")
    p.add_argument("--topic", required=True)
    p.add_argument("--hdfs-uri", default="hdfs://hdfs-namenode:9000")
    p.add_argument("--cassandra-host", default="cassandra")
    p.add_argument("--cassandra-keyspace", required=True)
    p.add_argument("--checkpoint-root", required=True)
    p.add_argument("--window-duration", default="1 minute")
    p.add_argument("--trigger-seconds", type=int, default=30)
    p.add_argument("--watermark-delay", default="10 minutes")
    p.add_argument("--alert-threshold", type=int, default=3)
    p.add_argument("--duration-sec", type=int, default=150)
    p.add_argument("--metrics-out", required=True)
    return p.parse_args()


def _percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    f = int(k)
    c = min(f + 1, len(s) - 1)
    if f == c:
        return s[f]
    return s[f] + (s[c] - s[f]) * (k - f)


def _make_cassandra_writer(keyspace: str, table: str, key_cols: list, e2e_latencies: list = None):
    def _write_batch(batch_df: DataFrame, epoch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        safe_df = batch_df
        for col_name in key_cols:
            safe_df = safe_df.filter(F.col(col_name).isNotNull())
        if e2e_latencies is not None and "max_ingested_ts" in safe_df.columns:
            row = safe_df.agg(F.max("max_ingested_ts").alias("mx")).collect()[0]
            max_ing_ts = row["mx"]
            out_df = safe_df.drop("max_ingested_ts")
        else:
            max_ing_ts = None
            out_df = safe_df.drop("max_ingested_ts") if "max_ingested_ts" in safe_df.columns else safe_df

        if not out_df.rdd.isEmpty():
            write_df_to_cassandra(out_df, keyspace, table)
            if e2e_latencies is not None and max_ing_ts is not None:
                now_utc = datetime.datetime.utcnow()
                if max_ing_ts.tzinfo is not None:
                    max_ing_ts = max_ing_ts.replace(tzinfo=None)
                lat = (now_utc - max_ing_ts).total_seconds()
                if 0.0 <= lat <= 600.0:
                    e2e_latencies.append(round(lat, 3))
    return _write_batch


def main() -> int:
    args = parse_args()
    spark = create_spark_session(
        app_name=f"B3-SpeedBench-{args.topic}",
        cassandra_host=args.cassandra_host,
        hdfs_uri=args.hdfs_uri,
        shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")),
        enable_event_log=False,
    )

    trigger_expr = f"{args.trigger_seconds} seconds"
    ckpt_root = args.checkpoint_root.rstrip("/")
    e2e_latencies: List[float] = []

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_stream = (
        raw_kafka.select(
            F.from_json(F.col("value").cast("string"), KAFKA_ACCIDENT_SCHEMA).alias("data")
        )
        .filter(F.col("data").isNotNull())
        .select("data.*")
    )

    enriched_stream = (
        clean_and_enrich_df(parsed_stream)
        .withColumn(
            "ingested_ts",
            F.to_timestamp(F.col("ingested_at"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withWatermark("event_ts", args.watermark_delay)
        .dropDuplicates(["id", "event_ts"])
    )

    rt_accidents = (
        enriched_stream.groupBy(F.window(F.col("event_ts"), args.window_duration).alias("win"))
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
            F.round(F.avg("distance_mi"), 3).alias("avg_distance_mi"),
            F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
            F.max("ingested_ts").alias("max_ingested_ts"),
        )
        .select(
            F.to_date(F.col("win.start")).alias("window_date"),
            F.col("win.start").alias("window_start"),
            F.col("accident_count"),
            F.col("avg_severity"),
            F.col("avg_distance_mi"),
            F.col("avg_risk_index"),
            F.col("max_ingested_ts"),
        )
    )

    q_accidents = (
        rt_accidents.writeStream.queryName("rt_accidents_by_window")
        .outputMode("update")
        .foreachBatch(
            _make_cassandra_writer(
                args.cassandra_keyspace,
                "rt_accidents_by_window",
                ["window_date", "window_start"],
                e2e_latencies=e2e_latencies,
            )
        )
        .option("checkpointLocation", f"{ckpt_root}/rt_accidents_by_window")
        .trigger(processingTime=trigger_expr)
        .start()
    )

    rt_severity = (
        enriched_stream.groupBy(
            F.window(F.col("event_ts"), args.window_duration).alias("win"),
            F.col("severity"),
        )
        .agg(F.count("*").cast("bigint").alias("accident_count"))
        .select(
            F.to_date(F.col("win.start")).alias("window_date"),
            F.col("win.start").alias("window_start"),
            F.col("severity"),
            F.col("accident_count"),
        )
    )

    q_severity = (
        rt_severity.writeStream.queryName("rt_severity_by_window")
        .outputMode("update")
        .foreachBatch(
            _make_cassandra_writer(
                args.cassandra_keyspace,
                "rt_severity_by_window",
                ["window_date", "window_start", "severity"],
            )
        )
        .option("checkpointLocation", f"{ckpt_root}/rt_severity_by_window")
        .trigger(processingTime=trigger_expr)
        .start()
    )

    rt_weather = (
        enriched_stream.groupBy(
            F.window(F.col("event_ts"), args.window_duration).alias("win"),
            F.col("weather_group"),
            F.col("weather_condition"),
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
        )
        .select(
            F.to_date(F.col("win.start")).alias("window_date"),
            F.col("win.start").alias("window_start"),
            F.col("weather_group"),
            F.col("weather_condition"),
            F.col("accident_count"),
            F.col("avg_severity"),
        )
    )

    q_weather = (
        rt_weather.writeStream.queryName("rt_weather_by_window")
        .outputMode("update")
        .foreachBatch(
            _make_cassandra_writer(
                args.cassandra_keyspace,
                "rt_weather_by_window",
                ["window_date", "window_start", "weather_group", "weather_condition"],
            )
        )
        .option("checkpointLocation", f"{ckpt_root}/rt_weather_by_window")
        .trigger(processingTime=trigger_expr)
        .start()
    )

    rt_states = (
        enriched_stream.groupBy(
            F.window(F.col("event_ts"), args.window_duration).alias("win"),
            F.col("state"),
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.sum(F.when(F.col("severity") >= 3, 1).otherwise(0))
            .cast("bigint")
            .alias("high_severity_count"),
            F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
            F.round(F.sum("risk_index"), 2).alias("sum_risk_index"),
        )
        .select(
            F.to_date(F.col("win.start")).alias("window_date"),
            F.col("win.start").alias("window_start"),
            F.col("state"),
            F.col("accident_count"),
            F.col("high_severity_count"),
            F.col("avg_risk_index"),
            F.col("sum_risk_index"),
        )
    )

    q_states = (
        rt_states.writeStream.queryName("rt_state_hotspots")
        .outputMode("update")
        .foreachBatch(
            _make_cassandra_writer(
                args.cassandra_keyspace,
                "rt_state_hotspots",
                ["window_date", "window_start", "state"],
            )
        )
        .option("checkpointLocation", f"{ckpt_root}/rt_state_hotspots")
        .trigger(processingTime=trigger_expr)
        .start()
    )

    rt_alerts = (
        enriched_stream.groupBy(
            F.window(F.col("event_ts"), "5 minutes", "150 seconds").alias("win"),
            F.col("state"),
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
        )
        .filter(
            (F.col("accident_count") >= args.alert_threshold)
            & (F.col("avg_severity") >= 3.0)
        )
        .select(
            F.to_date(F.col("win.start")).alias("alert_date"),
            F.col("win.start").alias("window_start"),
            F.col("state"),
            F.col("accident_count"),
            F.col("avg_severity"),
        )
    )

    q_alerts = (
        rt_alerts.writeStream.queryName("rt_anomaly_alerts")
        .outputMode("update")
        .foreachBatch(
            _make_cassandra_writer(
                args.cassandra_keyspace,
                "rt_anomaly_alerts",
                ["alert_date", "window_start", "state"],
            )
        )
        .option("checkpointLocation", f"{ckpt_root}/rt_anomaly_alerts")
        .trigger(processingTime=trigger_expr)
        .start()
    )

    queries = [q_accidents, q_severity, q_weather, q_states, q_alerts]
    seen_batches: Dict[str, set] = {q.name: set() for q in queries}
    progress_records: List[Dict[str, Any]] = []

    t_start = time.time()
    print(f"[b3_job] Started 5 queries on topic={args.topic}, trigger={trigger_expr}, watermark={args.watermark_delay}, duration={args.duration_sec}s", flush=True)

    while time.time() - t_start < args.duration_sec:
        time.sleep(2.0)
        for q in queries:
            try:
                recent = q.recentProgress or []
                for p in recent:
                    bid = p.get("batchId")
                    if bid is None or bid in seen_batches[q.name]:
                        continue
                    seen_batches[q.name].add(bid)
                    num_rows = int(p.get("numInputRows", 0) or 0)
                    in_rps = float(p.get("inputRowsPerSecond", 0.0) or 0.0)
                    proc_rps = float(p.get("processedRowsPerSecond", 0.0) or 0.0)
                    dur_map = p.get("durationMs") or {}
                    batch_dur = float(
                        p.get("batchDuration")
                        or dur_map.get("triggerExecution")
                        or 0.0
                    )
                    state_ops = p.get("stateOperators") or []
                    state_rows = sum(int(op.get("numRowsTotal", 0) or 0) for op in state_ops)
                    state_mem = sum(int(op.get("memoryUsedBytes", 0) or 0) for op in state_ops)
                    dropped_wm = sum(int(op.get("numRowsDroppedByWatermark", 0) or 0) for op in state_ops)
                    progress_records.append({
                        "query": q.name,
                        "batchId": bid,
                        "numInputRows": num_rows,
                        "inputRowsPerSecond": in_rps,
                        "processedRowsPerSecond": proc_rps,
                        "batchDuration": batch_dur,
                        "stateRowsTotal": state_rows,
                        "stateMemBytes": state_mem,
                        "numRowsDroppedByWatermark": dropped_wm,
                    })
            except Exception:
                pass

    # Final capture before stopping
    for q in queries:
        try:
            for p in (q.recentProgress or []):
                bid = p.get("batchId")
                if bid is not None and bid not in seen_batches[q.name]:
                    seen_batches[q.name].add(bid)
                    state_ops = p.get("stateOperators") or []
                    progress_records.append({
                        "query": q.name,
                        "batchId": bid,
                        "numInputRows": int(p.get("numInputRows", 0) or 0),
                        "inputRowsPerSecond": float(p.get("inputRowsPerSecond", 0.0) or 0.0),
                        "processedRowsPerSecond": float(p.get("processedRowsPerSecond", 0.0) or 0.0),
                        "batchDuration": float(
                            p.get("batchDuration")
                            or (p.get("durationMs") or {}).get("triggerExecution")
                            or 0.0
                        ),
                        "stateRowsTotal": sum(int(op.get("numRowsTotal", 0) or 0) for op in state_ops),
                        "stateMemBytes": sum(int(op.get("memoryUsedBytes", 0) or 0) for op in state_ops),
                        "numRowsDroppedByWatermark": sum(int(op.get("numRowsDroppedByWatermark", 0) or 0) for op in state_ops),
                    })
        except Exception:
            pass

    for q in queries:
        try:
            q.stop()
        except Exception:
            pass

    # Aggregate metrics on non-empty batches (skip batchId 0 startup spike where useful, report all non-zero input)
    non_empty = [r for r in progress_records if r["numInputRows"] > 0]
    acc_batches = [r for r in non_empty if r["query"] == "rt_accidents_by_window"]
    batch_durs = [r["batchDuration"] for r in non_empty]
    in_rates = [r["inputRowsPerSecond"] for r in acc_batches if r["inputRowsPerSecond"] > 0]
    proc_rates = [r["processedRowsPerSecond"] for r in acc_batches if r["processedRowsPerSecond"] > 0]

    # Sum state across queries per latest snapshot for max total state footprint
    max_state_by_q = {}
    max_mem_by_q = {}
    dropped_by_q = {}
    for r in progress_records:
        qn = r["query"]
        max_state_by_q[qn] = max(max_state_by_q.get(qn, 0), r["stateRowsTotal"])
        max_mem_by_q[qn] = max(max_mem_by_q.get(qn, 0), r["stateMemBytes"])
        dropped_by_q[qn] = dropped_by_q.get(qn, 0) + r["numRowsDroppedByWatermark"]

    summary = {
        "topic": args.topic,
        "trigger_sec": args.trigger_seconds,
        "watermark_delay": args.watermark_delay,
        "duration_sec": args.duration_sec,
        "batches_measured": len(non_empty),
        "acc_batches_measured": len(acc_batches),
        "total_input_rows": sum(r["numInputRows"] for r in acc_batches),
        "avg_input_rows_per_sec": round(sum(in_rates) / len(in_rates), 2) if in_rates else 0.0,
        "avg_processed_rows_per_sec": round(sum(proc_rates) / len(proc_rates), 2) if proc_rates else 0.0,
        "batch_dur_p50_ms": round(_percentile(batch_durs, 50), 1),
        "batch_dur_p95_ms": round(_percentile(batch_durs, 95), 1),
        "batch_dur_max_ms": round(max(batch_durs), 1) if batch_durs else 0.0,
        "e2e_latency_p50_s": round(_percentile(e2e_latencies, 50), 2),
        "e2e_latency_p95_s": round(_percentile(e2e_latencies, 95), 2),
        "e2e_samples": len(e2e_latencies),
        "state_rows_max": sum(max_state_by_q.values()),
        "state_mem_bytes_max": sum(max_mem_by_q.values()),
        "rows_dropped_watermark": sum(dropped_by_q.values()),
        "max_state_by_query": max_state_by_q,
        "dropped_by_query": dropped_by_q,
    }

    with open(args.metrics_out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print(f"[b3_job] SUMMARY: {json.dumps(summary)}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
