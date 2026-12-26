"""Spark job evaluating old vs v1.6 alert rules on exact same 10,000 Kafka events."""

import json
import sys

sys.path.insert(0, "/workspace/project/spark_jobs")
from pyspark.sql import functions as F

from common.schemas import KAFKA_ACCIDENT_SCHEMA
from common.transformations import (
    clean_and_enrich_df,
    create_spark_session,
    write_df_to_cassandra,
)


def main() -> int:
    topic = sys.argv[1]
    ks = sys.argv[2]
    spark = create_spark_session(
        app_name="B4-AlertNoiseEval",
        cassandra_host="cassandra",
        hdfs_uri="hdfs://hdfs-namenode:9000",
        shuffle_partitions=8,
        enable_event_log=False,
    )

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", "kafka-1:9092,kafka-2:9093,kafka-3:9094")
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), KAFKA_ACCIDENT_SCHEMA).alias("data"))
        .filter(F.col("data").isNotNull())
        .select("data.*")
    )
    enriched = clean_and_enrich_df(parsed).dropDuplicates(["id", "event_ts"]).cache()
    n_in = enriched.count()

    old_df = (
        enriched.groupBy(
            F.window("event_ts", "5 minutes", "1 minute").alias("win"),
            "state",
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
        )
        .filter((F.col("accident_count") >= 5) | (F.col("avg_severity") >= 3.0))
        .select(
            F.to_date("win.start").alias("alert_date"),
            F.col("win.start").alias("window_start"),
            "state",
            "accident_count",
            "avg_severity",
        )
        .cache()
    )

    new_df = (
        enriched.groupBy(
            F.window("event_ts", "5 minutes", "150 seconds").alias("win"),
            "state",
        )
        .agg(
            F.count("*").cast("bigint").alias("accident_count"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
        )
        .filter((F.col("accident_count") >= 3) & (F.col("avg_severity") >= 3.0))
        .select(
            F.to_date("win.start").alias("alert_date"),
            F.col("win.start").alias("window_start"),
            "state",
            "accident_count",
            "avg_severity",
        )
        .cache()
    )

    write_df_to_cassandra(old_df, ks, "rt_anomaly_alerts_old")
    write_df_to_cassandra(new_df, ks, "rt_anomaly_alerts_v16")

    def stats(df):
        r = df.agg(
            F.count("*").alias("total_alerts"),
            F.sum(F.when(F.col("accident_count") == 1, 1).otherwise(0)).alias("single_event_noise"),
            F.sum(F.when(F.col("accident_count") < 3, 1).otherwise(0)).alias("low_count_lt3"),
            F.round(F.avg("accident_count"), 2).alias("avg_count"),
            F.round(F.avg("avg_severity"), 3).alias("avg_sev"),
        ).collect()[0]
        return {
            "total_alerts": int(r["total_alerts"] or 0),
            "single_event_noise": int(r["single_event_noise"] or 0),
            "low_count_lt3": int(r["low_count_lt3"] or 0),
            "avg_count": float(r["avg_count"] or 0.0),
            "avg_sev": float(r["avg_sev"] or 0.0),
        }

    print("B4_JSON:" + json.dumps({"n_in": n_in, "old": stats(old_df), "v16": stats(new_df)}), flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
