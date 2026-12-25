"""Speed Layer: Spark Structured Streaming -> Cassandra Real-time Views.

Implements:
- Kafka Structured Streaming ingestion with failOnDataLoss=false
- Event-time watermarking (late-data handling) and stateful deduplication
- Custom UDF enrichment (weather hazard & composite risk index)
- 5 concurrent windowed streaming queries (tumbling + sliding anomaly alerts)
- Idempotent Cassandra upserts via spark-cassandra-connector (never drops tables!)
- HDFS checkpoints for fault-tolerance and exactly-once processing semantics
"""

import argparse
import os
import sys

_SPARK_JOBS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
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
    parser = argparse.ArgumentParser(description="Traffic Accidents Speed Layer (Spark Streaming)")
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.environ.get("KAFKA_TOPIC", "traffic-accidents-raw"),
    )
    parser.add_argument(
        "--hdfs-uri",
        default=os.environ.get("HDFS_URI", "hdfs://hdfs-namenode:9000"),
    )
    parser.add_argument(
        "--cassandra-host",
        default=os.environ.get("CASSANDRA_HOST", "cassandra"),
    )
    parser.add_argument(
        "--cassandra-keyspace",
        default=os.environ.get("CASSANDRA_KEYSPACE", "traffic_accidents"),
    )
    parser.add_argument(
        "--window-duration",
        default=os.environ.get("STREAM_WINDOW_DURATION", "1 minute"),
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=int(os.environ.get("STREAM_TRIGGER_SECONDS", "30")),
    )
    parser.add_argument(
        "--watermark-delay",
        default=os.environ.get("WATERMARK_DELAY", "10 minutes"),
    )
    parser.add_argument(
        "--alert-threshold",
        type=int,
        default=int(os.environ.get("ALERT_COUNT_THRESHOLD", "3")),
    )
    parser.add_argument(
        "--starting-offsets",
        default=os.environ.get("KAFKA_STARTING_OFFSETS", "latest"),
    )
    return parser.parse_args()


def _make_cassandra_writer(keyspace: str, table: str, key_cols: list):
    """Build a foreachBatch writer that performs idempotent Cassandra upserts."""
    def _write_batch(batch_df: DataFrame, epoch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        safe_df = batch_df
        for col_name in key_cols:
            safe_df = safe_df.filter(F.col(col_name).isNotNull())
        if not safe_df.rdd.isEmpty():
            write_df_to_cassandra(safe_df, keyspace, table)
            print(f"[speed_layer] epoch={epoch_id} upserted batch into {keyspace}.{table}")
    return _write_batch


def main() -> int:
    args = parse_args()
    spark = create_spark_session(
        app_name="TrafficAccidents-SpeedLayer",
        cassandra_host=args.cassandra_host,
        hdfs_uri=args.hdfs_uri,
        shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")),
    )

    ckpt_root = f"{args.hdfs_uri.rstrip('/')}/checkpoints/speed_layer"
    trigger_expr = f"{args.trigger_seconds} seconds"

    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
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

    # Enrich + Watermark + Deduplicate to guarantee exactly-once state updates
    enriched_stream = (
        clean_and_enrich_df(parsed_stream)
        .withWatermark("event_ts", args.watermark_delay)
        .dropDuplicates(["id", "event_ts"])
    )

    # 1. Overall windowed accident metrics
    rt_accidents = (
        enriched_stream.groupBy(F.window(F.col("event_ts"), args.window_duration).alias("win"))
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
            F.round(F.avg("distance_mi"), 3).alias("avg_distance_mi"),
            F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
        )
        .select(
            F.to_date(F.col("win.start")).alias("window_date"),
            F.col("win.start").alias("window_start"),
            F.col("accident_count"),
            F.col("avg_severity"),
            F.col("avg_distance_mi"),
            F.col("avg_risk_index"),
        )
    )

    q_accidents = (
        rt_accidents.writeStream.queryName("rt_accidents_by_window")
        .outputMode("update")
        .foreachBatch(
            _make_cassandra_writer(
                args.cassandra_keyspace, "rt_accidents_by_window", ["window_date", "window_start"]
            )
        )
        .option("checkpointLocation", f"{ckpt_root}/rt_accidents_by_window")
        .trigger(processingTime=trigger_expr)
        .start()
    )

    # 2. Severity distribution per time window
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

    # 3. Weather condition breakdown per time window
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

    # 4. Per-state real-time hotspot metrics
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

    # 5. Sliding-window real-time anomaly alerts (5m window, 2.5m / 150s slide)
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

    print(
        f"[speed_layer] Active streaming queries: "
        f"{[q.name for q in (q_accidents, q_severity, q_weather, q_states, q_alerts)]}"
    )
    spark.streams.awaitAnyTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
