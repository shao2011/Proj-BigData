"""Bronze Archiver: Kafka -> HDFS Snappy Parquet (+ Kafka DLQ routing).

Consumes JSON records from Kafka, routes malformed/invalid payloads to a
Dead-Letter Queue (DLQ) topic, deduplicates valid events with event-time
watermarking, and writes Snappy-compressed Parquet partitioned by
year_month (yyyy-MM) into /data/accidents/bronze/stream with 60-second
micro-batches and HDFS checkpointing, isolating FileStreamSink's
_spark_metadata from bulk-loaded Parquet files (ADR-009).
"""

import argparse
import os
import sys

_SPARK_JOBS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_JOBS_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_ROOT)

from pyspark.sql import functions as F

from common.schemas import KAFKA_ACCIDENT_SCHEMA
from common.transformations import create_spark_session, parse_timestamp_col


def parse_args():
    parser = argparse.ArgumentParser(description="Kafka to HDFS Bronze Parquet Archiver")
    parser.add_argument(
        "--kafka-bootstrap",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.environ.get("KAFKA_TOPIC", "traffic-accidents-raw"),
    )
    parser.add_argument(
        "--dlq-topic",
        default=os.environ.get("KAFKA_DLQ_TOPIC", "traffic-accidents-dlq"),
    )
    parser.add_argument(
        "--hdfs-uri",
        default=os.environ.get("HDFS_URI", "hdfs://hdfs-namenode:9000"),
    )
    parser.add_argument(
        "--starting-offsets",
        default=os.environ.get("KAFKA_STARTING_OFFSETS", "earliest"),
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=int(os.environ.get("BRONZE_TRIGGER_SECONDS", "60")),
    )
    parser.add_argument(
        "--watermark-delay",
        default=os.environ.get("WATERMARK_DELAY", "10 minutes"),
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = create_spark_session(
        app_name="TrafficAccidents-Bronze-KafkaToHDFS",
        hdfs_uri=args.hdfs_uri,
        shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")),
    )

    bronze_stream_path = f"{args.hdfs_uri.rstrip('/')}/data/accidents/bronze/stream"
    bronze_ckpt = f"{args.hdfs_uri.rstrip('/')}/checkpoints/kafka_to_hdfs"
    dlq_ckpt = f"{args.hdfs_uri.rstrip('/')}/checkpoints/kafka_to_dlq"

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    decoded = (
        raw_stream.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_value"),
            F.col("topic").alias("source_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .withColumn("parsed", F.from_json(F.col("raw_value"), KAFKA_ACCIDENT_SCHEMA))
    )

    is_valid_expr = (
        F.col("parsed").isNotNull()
        & F.col("parsed.id").isNotNull()
        & (F.length(F.trim(F.col("parsed.state"))) == 2)
        & F.col("parsed.start_time").isNotNull()
        & F.col("parsed.severity").between(1, 4)
    )

    # DLQ stream for malformed JSON or constraint failures
    dlq_df = decoded.filter(~is_valid_expr).select(
        F.coalesce(F.col("kafka_key"), F.lit("dlq")).alias("key"),
        F.to_json(
            F.struct(
                F.col("raw_value"),
                F.col("source_topic"),
                F.col("kafka_partition"),
                F.col("kafka_offset"),
                F.when(F.col("parsed").isNull(), F.lit("malformed_json"))
                .otherwise(F.lit("schema_validation_failed"))
                .alias("dlq_reason"),
                F.current_timestamp().alias("dlq_ts"),
            )
        ).alias("value"),
    )

    dlq_query = (
        dlq_df.writeStream.queryName("bronze_dlq_router")
        .format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("topic", args.dlq_topic)
        .option("checkpointLocation", dlq_ckpt)
        .outputMode("append")
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )

    # Valid stream -> deduplicate with watermark -> Snappy Parquet partitioned by year_month (yyyy-MM)
    valid_df = (
        decoded.filter(is_valid_expr)
        .select("parsed.*")
        .withColumn(
            "event_ts",
            F.coalesce(
                parse_timestamp_col(F.col("event_ts")),
                F.current_timestamp(),
            ),
        )
        .withColumn("start_ts_tmp", parse_timestamp_col(F.col("start_time")))
        .withColumn(
            "event_date",
            F.coalesce(F.to_date(F.col("start_ts_tmp")), F.to_date(F.col("event_ts"))),
        )
        .withColumn("year_month", F.date_format(F.col("event_date"), "yyyy-MM"))
        .withColumn("state", F.upper(F.trim(F.col("state"))))
        .drop("start_ts_tmp")
        .withWatermark("event_ts", args.watermark_delay)
        .dropDuplicates(["id", "event_ts"])
        .repartition(F.col("year_month"))
    )

    bronze_query = (
        valid_df.writeStream.queryName("bronze_parquet_archiver")
        .format("parquet")
        .option("path", bronze_stream_path)
        .option("checkpointLocation", bronze_ckpt)
        .option("compression", "snappy")
        .partitionBy("year_month")
        .outputMode("append")
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )

    print(
        f"[kafka_to_hdfs] Started streaming: topic={args.topic} -> {bronze_stream_path} "
        f"(dlq={args.dlq_topic}, trigger={args.trigger_seconds}s)"
    )
    spark.streams.awaitAnyTermination()
    dlq_query.stop()
    bronze_query.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
