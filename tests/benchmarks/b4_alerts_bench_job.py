"""Spark job for B4 Alert Noise Reduction comparison (2 parallel queries on same stream)."""

import argparse
import os
import sys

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


def _make_writer(keyspace: str, table: str):
    def _write_batch(batch_df: DataFrame, epoch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        safe_df = batch_df.filter(
            F.col("alert_date").isNotNull()
            & F.col("window_start").isNotNull()
            & F.col("state").isNotNull()
        )
        if not safe_df.rdd.isEmpty():
            write_df_to_cassandra(safe_df, keyspace, table)
    return _write_batch


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--topic", required=True)
    p.add_argument("--keyspace", required=True)
    p.add_argument("--checkpoint-root", required=True)
    args = p.parse_args()

    spark = create_spark_session(
        app_name="B4-AlertNoiseComparison",
        cassandra_host="cassandra",
        hdfs_uri="hdfs://hdfs-namenode:9000",
        shuffle_partitions=8,
        enable_event_log=False,
    )

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka-1:9092,kafka-2:9093,kafka-3:9094")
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

    enriched = (
        clean_and_enrich_df(parsed_stream)
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["id", "event_ts"])
    )

    # Old rule: window(5m, 1m), (count >= 5) OR (avg_severity >= 3.0)
    old_alerts = (
        enriched.groupBy(
            F.window(F.col("event_ts"), "5 minutes", "1 minute").alias("win"),
            F.col("state"),
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
        )
        .filter((F.col("accident_count") >= 5) | (F.col("avg_severity") >= 3.0))
        .select(
            F.to_date(F.col("win.start")).alias("alert_date"),
            F.col("win.start").alias("window_start"),
            F.col("state"),
            F.col("accident_count"),
            F.col("avg_severity"),
        )
    )

    # New v1.6 rule: window(5m, 150s), (count >= 3) AND (avg_severity >= 3.0)
    new_alerts = (
        enriched.groupBy(
            F.window(F.col("event_ts"), "5 minutes", "150 seconds").alias("win"),
            F.col("state"),
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
        )
        .filter((F.col("accident_count") >= 3) & (F.col("avg_severity") >= 3.0))
        .select(
            F.to_date(F.col("win.start")).alias("alert_date"),
            F.col("win.start").alias("window_start"),
            F.col("state"),
            F.col("accident_count"),
            F.col("avg_severity"),
        )
    )

    ckpt_root = args.checkpoint_root.rstrip("/")
    q_old = (
        old_alerts.writeStream.queryName("b4_alerts_old")
        .outputMode("update")
        .foreachBatch(_make_writer(args.keyspace, "rt_anomaly_alerts_old"))
        .option("checkpointLocation", f"{ckpt_root}/old")
        .trigger(availableNow=True)
        .start()
    )
    q_new = (
        new_alerts.writeStream.queryName("b4_alerts_v16")
        .outputMode("update")
        .foreachBatch(_make_writer(args.keyspace, "rt_anomaly_alerts_v16"))
        .option("checkpointLocation", f"{ckpt_root}/v16")
        .trigger(availableNow=True)
        .start()
    )

    q_old.awaitTermination()
    q_new.awaitTermination()
    print("[b4_job] Both streaming queries finished availableNow batch.", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
