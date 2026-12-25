"""Batch Layer: HDFS Bronze Parquet -> Silver Bucketed Lake -> Cassandra Batch Views.

Demonstrates all 6 intermediate Spark techniques required by IT4931:
1. Complex Aggregations: Window functions (dense_rank, rowsBetween moving avg, lag),
   Pivot (state x severity), Unpivot via stack() (road infrastructure features),
   and custom percentile_approx aggregations.
2. Multi-stage Transformations & UDFs: Cleaning, duration clamping, weather hazard
   classification UDF, time-slot UDF, and composite risk index UDF.
3. Joins: Explicit Broadcast Joins with dimension tables (us_states_dim,
   weather_severity_dim) and explicit Sort-Merge Join (hint("merge")) against
   historical baseline aggregates.
4. Performance Optimization: Partition pruning (year_month partition filters +
   event_date/state Parquet pushdown), Silver storage partitioned by year_month
   with in-memory state hash repartitioning, StorageLevel.MEMORY_AND_DISK caching,
   and formatted execution plan inspection.
5. Interoperability with Streaming: Writes batch watermark cutoff to batch_metadata
   for seamless Lambda Serving merge in Trino.
6. Statistical & Time-Series Analytics: Rolling 3-hour moving averages, hour-over-hour
   deltas, percentiles (p50/p90/p99), and Z-score anomaly detection.
"""

import argparse
import os
import sys
import time
from typing import Optional

_SPARK_JOBS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_JOBS_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_ROOT)

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.schemas import STATES_DIM_SCHEMA, WEATHER_DIM_SCHEMA
from common.transformations import (
    clean_and_enrich_df,
    create_spark_session,
    write_df_to_cassandra,
)


def parse_args():
    parser = argparse.ArgumentParser(description="Traffic Accidents Lambda Batch Layer")
    parser.add_argument(
        "--hdfs-uri",
        default=os.environ.get("HDFS_URI", "hdfs://hdfs-namenode:9000"),
    )
    parser.add_argument(
        "--bronze-path",
        default=os.environ.get("BRONZE_PATH", ""),
    )
    parser.add_argument(
        "--silver-path",
        default=os.environ.get("SILVER_PATH", ""),
    )
    parser.add_argument(
        "--reference-dir",
        default=os.environ.get("REFERENCE_DIR", "/workspace/project/data/reference"),
    )
    parser.add_argument(
        "--cassandra-host",
        default=os.environ.get("CASSANDRA_HOST", "cassandra"),
    )
    parser.add_argument(
        "--cassandra-keyspace",
        default=os.environ.get("CASSANDRA_KEYSPACE", "traffic_accidents"),
    )
    parser.add_argument("--start-date", default=None, help="Partition pruning start YYYY-MM-DD")
    parser.add_argument("--end-date", default=None, help="Partition pruning end YYYY-MM-DD")
    parser.add_argument("--states", default=None, help="Comma-separated state filter (e.g. CA,TX)")
    parser.add_argument(
        "--explain-out",
        default=os.environ.get("EXPLAIN_OUTPUT_PATH", "/tmp/spark_explain_plans.txt"),
    )
    parser.add_argument("--skip-cassandra", action="store_true")
    return parser.parse_args()


def _capture_explain(spark: SparkSession, df: DataFrame, title: str, buffer: list) -> None:
    """Capture physical execution plan string for architecture verification."""
    try:
        plan_str = df._jdf.queryExecution().executedPlan().toString()
        buffer.append(f"\n=== {title} ===\n{plan_str}\n")
    except Exception as exc:
        buffer.append(f"\n=== {title} ===\n(unable to extract plan: {exc})\n")


def load_dimension(spark: SparkSession, local_path: str, hdfs_path: str, schema) -> DataFrame:
    if os.path.isfile(local_path):
        return spark.read.option("header", "true").schema(schema).csv(f"file://{local_path}")
    return spark.read.option("header", "true").schema(schema).csv(hdfs_path)


def build_state_risk_summary(
    silver_df: DataFrame, states_dim: DataFrame, weather_dim: DataFrame, plans: list, spark: SparkSession
) -> DataFrame:
    """Technique: Multi-Join with explicit Broadcast Joins for small dimension tables."""
    enriched = (
        silver_df.join(
            F.broadcast(states_dim),
            silver_df["state"] == states_dim["state_code"],
            "left",
        )
        .join(
            F.broadcast(weather_dim),
            silver_df["weather_condition"] == weather_dim["raw_condition"],
            "left",
        )
    )
    _capture_explain(spark, enriched, "Broadcast Join (Silver x States x Weather)", plans)

    summary = (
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
            F.sum(F.when(F.col("severity") >= 3, 1).otherwise(0))
            .cast("bigint")
            .alias("high_severity_accidents"),
            F.round(F.avg("severity"), 3).alias("avg_severity"),
            F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
        )
        .withColumn(
            "accidents_per_100k_pop",
            F.when(F.col("pop") > 0, F.round((F.col("total_accidents") * 100000.0) / F.col("pop"), 2))
            .otherwise(F.lit(0.0)),
        )
        .withColumn(
            "accidents_per_10k_drivers",
            F.when(
                F.col("drivers_k") > 0,
                F.round((F.col("total_accidents") * 10.0) / F.col("drivers_k"), 2),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("updated_at", F.current_timestamp())
        .drop("pop", "drivers_k")
    )
    return summary


def build_city_hotspots(silver_df: DataFrame) -> DataFrame:
    """Technique: Window Function (dense_rank) for Top-10 hotspot cities per state."""
    city_weather = (
        silver_df.groupBy("state", "city", "weather_group")
        .count()
        .withColumn(
            "w_rank",
            F.row_number().over(
                Window.partitionBy("state", "city").orderBy(F.desc("count"))
            ),
        )
        .filter(F.col("w_rank") == 1)
        .select(
            "state",
            "city",
            F.col("weather_group").alias("dominant_weather_group"),
        )
    )

    city_agg = silver_df.groupBy("state", "city").agg(
        F.count("*").cast("bigint").alias("accident_count"),
        F.round(F.avg("severity"), 3).alias("avg_severity"),
        F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
    )

    ranked = (
        city_agg.join(city_weather, on=["state", "city"], how="left")
        .withColumn(
            "city_rank",
            F.dense_rank().over(
                Window.partitionBy("state").orderBy(F.desc("accident_count"), F.asc("city"))
            ),
        )
        .filter(F.col("city_rank") <= 10)
        .select(
            "state",
            "city_rank",
            "city",
            "accident_count",
            "avg_severity",
            "avg_risk_index",
            F.coalesce(F.col("dominant_weather_group"), F.lit("Other")).alias(
                "dominant_weather_group"
            ),
        )
    )
    return ranked


def build_hourly_trends(silver_df: DataFrame) -> DataFrame:
    """Technique: Time-series rolling Window (3h moving avg, lag) + percentile_approx."""
    hourly = silver_df.groupBy("event_date", "event_hour").agg(
        F.first("time_slot").alias("time_slot"),
        F.count("*").cast("bigint").alias("accident_count"),
        F.expr("percentile_approx(duration_min, array(0.5, 0.9, 0.99))").alias("dur_pcts"),
        F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
    )

    win_order = Window.partitionBy("event_date").orderBy("event_hour")
    win_rolling_3h = win_order.rowsBetween(-2, 0)

    trends = (
        hourly.withColumn("moving_avg_3h", F.round(F.avg("accident_count").over(win_rolling_3h), 2))
        .withColumn(
            "prev_hour_count",
            F.coalesce(F.lag("accident_count", 1).over(win_order), F.lit(0)).cast("bigint"),
        )
        .withColumn("hour_delta", (F.col("accident_count") - F.col("prev_hour_count")).cast("bigint"))
        .withColumn("p50_duration_min", F.round(F.col("dur_pcts")[0], 2))
        .withColumn("p90_duration_min", F.round(F.col("dur_pcts")[1], 2))
        .withColumn("p99_duration_min", F.round(F.col("dur_pcts")[2], 2))
        .drop("dur_pcts")
    )
    return trends


def build_severity_pivot(silver_df: DataFrame) -> DataFrame:
    """Technique: Pivot operation across severity levels 1..4 per state."""
    pivoted = (
        silver_df.groupBy("state")
        .pivot("severity", [1, 2, 3, 4])
        .count()
        .na.fill(0)
        .select(
            F.col("state"),
            F.col("1").cast("bigint").alias("sev_1_count"),
            F.col("2").cast("bigint").alias("sev_2_count"),
            F.col("3").cast("bigint").alias("sev_3_count"),
            F.col("4").cast("bigint").alias("sev_4_count"),
        )
        .withColumn(
            "total_count",
            (
                F.col("sev_1_count")
                + F.col("sev_2_count")
                + F.col("sev_3_count")
                + F.col("sev_4_count")
            ).cast("bigint"),
        )
        .withColumn(
            "severe_ratio",
            F.when(
                F.col("total_count") > 0,
                F.round((F.col("sev_3_count") + F.col("sev_4_count")) / F.col("total_count"), 4),
            ).otherwise(F.lit(0.0)),
        )
    )
    return pivoted


def build_road_feature_impact(silver_df: DataFrame) -> DataFrame:
    """Technique: Unpivot using Spark SQL stack() over road infrastructure booleans."""
    unpivoted = silver_df.select(
        F.expr(
            "stack(3, 'junction', junction, 'traffic_signal', traffic_signal, 'crossing', crossing) "
            "as (road_feature, present_flag)"
        ),
        F.col("severity"),
        F.col("duration_min"),
        F.col("risk_index"),
    )

    impact = unpivoted.groupBy("road_feature", "present_flag").agg(
        F.count("*").cast("bigint").alias("accident_count"),
        F.round(
            F.avg(F.when(F.col("severity") >= 3, 1.0).otherwise(0.0)), 4
        ).alias("high_severity_rate"),
        F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
        F.round(F.avg("risk_index"), 2).alias("avg_risk_index"),
    )
    return impact


def build_anomaly_events(silver_df: DataFrame, plans: list, spark: SparkSession) -> DataFrame:
    """Technique: Explicit Sort-Merge Join + Z-score anomaly detection."""
    daily_city_hour = silver_df.groupBy("event_date", "state", "city", "event_hour").agg(
        F.count("*").cast("bigint").alias("observed_count"),
        F.round(F.avg("severity"), 3).alias("avg_severity"),
    )

    # Historical baseline per (state, city, event_hour)
    baseline = daily_city_hour.groupBy("state", "city", "event_hour").agg(
        F.round(F.avg("observed_count"), 3).alias("baseline_mean"),
        F.round(F.coalesce(F.stddev_pop("observed_count"), F.lit(0.0)), 3).alias("baseline_stddev"),
    )

    # Force Sort-Merge Join (suitable for large-to-large joins) via Spark hint("merge")
    joined = daily_city_hour.hint("merge").join(
        baseline.hint("merge"),
        on=["state", "city", "event_hour"],
        how="inner",
    )
    _capture_explain(spark, joined, "Sort-Merge Join (Observed x Baseline)", plans)

    anomalies = (
        joined.withColumn(
            "z_score",
            F.when(
                F.col("baseline_stddev") > 0.0,
                F.round(
                    (F.col("observed_count") - F.col("baseline_mean")) / F.col("baseline_stddev"),
                    3,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn("severity_anomaly_flag", F.col("avg_severity") >= 3.0)
        .filter((F.col("z_score") >= 2.0) & (F.col("observed_count") >= 3))
        .select(
            "event_date",
            "state",
            "city",
            "event_hour",
            "observed_count",
            "baseline_mean",
            "baseline_stddev",
            "z_score",
            "avg_severity",
            "severity_anomaly_flag",
        )
    )
    return anomalies


def main() -> int:
    t0 = time.time()
    args = parse_args()
    hdfs_root = args.hdfs_uri.rstrip("/")
    bronze_path = args.bronze_path or f"{hdfs_root}/data/accidents/bronze"
    silver_path = args.silver_path or f"{hdfs_root}/data/accidents/silver"

    shuffle_partitions = int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
    spark = create_spark_session(
        app_name="TrafficAccidents-BatchLayer",
        cassandra_host=None if args.skip_cassandra else args.cassandra_host,
        hdfs_uri=args.hdfs_uri,
        shuffle_partitions=shuffle_partitions,
    )
    plans = []

    # Read Bronze Parquet with optional Partition Pruning predicates
    bronze_df = spark.read.parquet(bronze_path)
    has_year_month = "year_month" in bronze_df.columns
    if args.start_date:
        if has_year_month:
            bronze_df = bronze_df.filter(F.col("year_month") >= F.lit(args.start_date[:7]))
        bronze_df = bronze_df.filter(F.col("event_date") >= F.lit(args.start_date))
    if args.end_date:
        if has_year_month:
            bronze_df = bronze_df.filter(F.col("year_month") <= F.lit(args.end_date[:7]))
        bronze_df = bronze_df.filter(F.col("event_date") <= F.lit(args.end_date))
    if args.states:
        state_list = [s.strip().upper() for s in args.states.split(",") if s.strip()]
        if state_list:
            bronze_df = bronze_df.filter(F.col("state").isin(state_list))

    _capture_explain(spark, bronze_df, "Bronze Read with Partition Pruning", plans)

    # Stage 1: Multi-stage cleaning, UDF enrichment, Silver storage & MEMORY_AND_DISK caching
    silver_df = (
        clean_and_enrich_df(bronze_df)
        .dropDuplicates(["id"])
        .repartition(shuffle_partitions, F.col("state"), F.col("year_month"))
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    total_rows = silver_df.count()
    print(f"[batch_layer] Loaded and cached Silver rows: {total_rows}")

    if total_rows == 0:
        print("[batch_layer] No records found in Bronze lake. Exiting cleanly.")
        silver_df.unpersist()
        spark.stop()
        return 0

    # Write partitioned Silver table (year_month) for fast downstream analytical queries
    (
        silver_df.repartition(F.col("year_month"))
        .write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("year_month")
        .parquet(silver_path)
    )

    states_dim = load_dimension(
        spark,
        os.path.join(args.reference_dir, "us_states_dim.csv"),
        f"{hdfs_root}/data/reference/us_states_dim",
        STATES_DIM_SCHEMA,
    )
    weather_dim = load_dimension(
        spark,
        os.path.join(args.reference_dir, "weather_severity_dim.csv"),
        f"{hdfs_root}/data/reference/weather_severity_dim",
        WEATHER_DIM_SCHEMA,
    )

    # Compute all 6 Batch Views
    state_risk_df = build_state_risk_summary(silver_df, states_dim, weather_dim, plans, spark)
    city_hotspots_df = build_city_hotspots(silver_df)
    hourly_trends_df = build_hourly_trends(silver_df)
    severity_pivot_df = build_severity_pivot(silver_df)
    road_feature_df = build_road_feature_impact(silver_df)
    anomalies_df = build_anomaly_events(silver_df, plans, spark)

    max_stats = silver_df.agg(
        F.max("event_ts").alias("last_batch_cutoff"),
        F.max("event_date").alias("max_event_date"),
    ).collect()[0]

    elapsed = round(time.time() - t0, 3)

    if not args.skip_cassandra:
        ks = args.cassandra_keyspace
        write_df_to_cassandra(state_risk_df, ks, "batch_state_risk_summary")
        write_df_to_cassandra(city_hotspots_df, ks, "batch_city_hotspots")
        write_df_to_cassandra(hourly_trends_df, ks, "batch_hourly_trends")
        write_df_to_cassandra(severity_pivot_df, ks, "batch_severity_pivot")
        write_df_to_cassandra(road_feature_df, ks, "batch_road_feature_impact")
        write_df_to_cassandra(anomalies_df, ks, "batch_anomaly_events")

        meta_df = spark.createDataFrame(
            [
                (
                    "accidents_batch",
                    max_stats["last_batch_cutoff"],
                    max_stats["max_event_date"],
                    int(total_rows),
                    float(elapsed),
                )
            ],
            schema="job_name STRING, last_batch_cutoff TIMESTAMP, max_event_date DATE, rows_processed BIGINT, duration_sec DOUBLE",
        ).withColumn("updated_at", F.current_timestamp())
        write_df_to_cassandra(meta_df, ks, "batch_metadata")
        print(f"[batch_layer] Written all 6 batch views + metadata to Cassandra keyspace={ks}")
    else:
        print(
            "[batch_layer] --skip-cassandra enabled; counts:",
            {
                "state_risk": state_risk_df.count(),
                "city_hotspots": city_hotspots_df.count(),
                "hourly_trends": hourly_trends_df.count(),
                "severity_pivot": severity_pivot_df.count(),
                "road_features": road_feature_df.count(),
                "anomalies": anomalies_df.count(),
            },
        )

    if args.explain_out:
        try:
            os.makedirs(os.path.dirname(os.path.abspath(args.explain_out)), exist_ok=True)
            with open(args.explain_out, "w", encoding="utf-8") as handle:
                handle.write("\n".join(plans))
        except OSError as exc:
            print(f"[batch_layer] Warning: could not write explain plans: {exc}")

    silver_df.unpersist()
    print(f"[batch_layer] Completed rows={total_rows} in {elapsed}s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
