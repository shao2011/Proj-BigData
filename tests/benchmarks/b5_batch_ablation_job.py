"""Standalone B5 Spark Batch Optimization A/B Test job.

Mirrors batch_layer.py (SKIP_CASSANDRA=1, full 7.73M Bronze, temp Silver path)
with ablation modes: v16_full, no_cache, no_broadcast, no_aqe.
Does NOT modify production batch_layer.py or production /data/accidents/silver.
"""

import argparse
import json
import os
import sys
import time

_SPARK_JOBS_ROOT = "/workspace/project/spark_jobs"
if _SPARK_JOBS_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_ROOT)

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch.batch_layer import (
    build_anomaly_events,
    build_city_hotspots,
    build_hourly_trends,
    build_road_feature_impact,
    build_severity_pivot,
    build_state_risk_summary,
    load_dimension,
)
from common.schemas import STATES_DIM_SCHEMA, WEATHER_DIM_SCHEMA
from common.transformations import clean_and_enrich_df


def build_state_risk_no_broadcast(silver_df, states_dim, weather_dim, plans, spark):
    enriched = (
        silver_df.join(states_dim, silver_df["state"] == states_dim["state_code"], "left")
        .join(weather_dim, silver_df["weather_condition"] == weather_dim["raw_condition"], "left")
    )
    try:
        plans.append(f"\n=== No-Broadcast Join ===\n{enriched._jdf.queryExecution().executedPlan().toString()}\n")
    except Exception:
        pass
    return (
        enriched.groupBy(
            F.coalesce(F.col("region"), F.lit("Unknown")).alias("region"),
            F.col("state"),
        )
        .agg(
            F.coalesce(F.first("state_name"), F.col("state")).alias("state_name"),
            F.coalesce(F.first("division"), F.lit("Unknown")).alias("division"),
            F.first("population_2022").alias("pop"),
            F.first("licensed_drivers_k").alias("drivers_k"),
            F.count("*").cast("bigint").alias("total_accidents"),
            F.sum(F.when(F.col("severity") >= 3, 1).otherwise(0)).cast("bigint").alias("high_severity_accidents"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
            F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
        )
        .withColumn(
            "accidents_per_100k_pop",
            F.when(F.col("pop") > 0, F.round((F.col("total_accidents") * 100000.0) / F.col("pop"), 2)).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "accidents_per_10k_drivers",
            F.when(F.col("drivers_k") > 0, F.round((F.col("total_accidents") * 10.0) / F.col("drivers_k"), 2)).otherwise(F.lit(0.0)),
        )
        .withColumn("updated_at", F.current_timestamp())
        .drop("pop", "drivers_k")
    )


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--mode", required=True, choices=["v16_full", "no_cache", "no_broadcast", "no_aqe"])
    p.add_argument("--hdfs-uri", default="hdfs://hdfs-namenode:9000")
    p.add_argument("--silver-out", default="hdfs://hdfs-namenode:9000/tmp/bench_b5_silver")
    p.add_argument("--reference-dir", default="/workspace/project/data/reference")
    p.add_argument("--shuffle-partitions", type=int, default=64)
    p.add_argument("--meta-out", required=True)
    args = p.parse_args()

    t0 = time.time()
    builder = (
        SparkSession.builder.appName(f"B5-Ablation-{args.mode}")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.defaultFS", args.hdfs_uri)
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:///tmp/spark-events")
    )
    if args.mode == "no_aqe":
        builder = (
            builder.config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.adaptive.skewJoin.enabled", "false")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
        )
    else:
        builder = (
            builder.config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        )
    if args.mode == "no_broadcast":
        builder = builder.config("spark.sql.autoBroadcastJoinThreshold", "-1")

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    app_id = spark.sparkContext.applicationId

    bronze_path = f"{args.hdfs_uri.rstrip('/')}/data/accidents/bronze"
    # Bypass _spark_metadata FileStreamSinkLog written by kafka_to_hdfs.py so all 87 partitions (7.73M rows) are read
    bronze_df = spark.read.option("basePath", bronze_path).parquet(f"{bronze_path}/year_month=*")
    plans = []

    silver_df = (
        clean_and_enrich_df(bronze_df)
        .dropDuplicates(["id"])
        .repartition(args.shuffle_partitions, F.col("state"), F.col("year_month"))
    )
    if args.mode != "no_cache":
        silver_df = silver_df.persist(StorageLevel.MEMORY_AND_DISK)

    total_rows = silver_df.count()

    (
        silver_df.repartition(F.col("year_month"))
        .write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("year_month")
        .parquet(args.silver_out)
    )

    states_dim = load_dimension(
        spark,
        os.path.join(args.reference_dir, "us_states_dim.csv"),
        f"{args.hdfs_uri.rstrip('/')}/data/reference/us_states_dim",
        STATES_DIM_SCHEMA,
    )
    weather_dim = load_dimension(
        spark,
        os.path.join(args.reference_dir, "weather_severity_dim.csv"),
        f"{args.hdfs_uri.rstrip('/')}/data/reference/weather_severity_dim",
        WEATHER_DIM_SCHEMA,
    )

    if args.mode == "no_broadcast":
        state_risk_df = build_state_risk_no_broadcast(silver_df, states_dim, weather_dim, plans, spark)
    else:
        state_risk_df = build_state_risk_summary(silver_df, states_dim, weather_dim, plans, spark)

    city_hotspots_df = build_city_hotspots(silver_df)
    hourly_trends_df = build_hourly_trends(silver_df)
    severity_pivot_df = build_severity_pivot(silver_df)
    road_feature_df = build_road_feature_impact(silver_df)
    anomalies_df = build_anomaly_events(silver_df, plans, spark)

    counts = {
        "state_risk": state_risk_df.count(),
        "city_hotspots": city_hotspots_df.count(),
        "hourly_trends": hourly_trends_df.count(),
        "severity_pivot": severity_pivot_df.count(),
        "road_features": road_feature_df.count(),
        "anomalies": anomalies_df.count(),
    }
    _ = silver_df.agg(F.max("event_ts"), F.max("event_date")).collect()

    elapsed = round(time.time() - t0, 3)
    plan_text = "\n".join(plans)
    has_bhj = "BroadcastHashJoin" in plan_text
    has_smj = "SortMergeJoin" in plan_text
    has_aqe = "AdaptiveSparkPlan" in plan_text

    if args.mode != "no_cache":
        silver_df.unpersist()

    meta = {
        "mode": args.mode,
        "app_id": app_id,
        "rows_processed": total_rows,
        "spark_internal_sec": elapsed,
        "counts": counts,
        "plan_has_broadcast_hash_join": has_bhj,
        "plan_has_sort_merge_join": has_smj,
        "plan_has_aqe": has_aqe,
    }
    with open(args.meta_out, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    print(f"[b5_job] META: {json.dumps(meta)}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
