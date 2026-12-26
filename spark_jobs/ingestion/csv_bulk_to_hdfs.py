"""Historical Bulk Loader: 46-col Kaggle US Accidents CSV -> HDFS Bronze Parquet.

Loads either the bundled sample CSV or the full multi-million-row Kaggle
US_Accidents_March23.csv into the canonical Bronze bulk Parquet lake on HDFS
(/data/accidents/bronze/bulk), partitioned by year_month (yyyy-MM) with Snappy
compression (ADR-009). Optionally uploads reference dimension CSVs to HDFS as well.
"""

import argparse
import os
import sys

_SPARK_JOBS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_JOBS_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_ROOT)

from pyspark.sql import functions as F

from common.schemas import RAW_KAGGLE_CSV_SCHEMA
from common.transformations import create_spark_session, parse_timestamp_col


def parse_args():
    parser = argparse.ArgumentParser(description="Bulk load Kaggle CSV into HDFS Bronze Parquet")
    parser.add_argument(
        "--input-csv",
        default=os.environ.get(
            "BULK_INPUT_CSV", "/workspace/project/data/sample/2022-09-06.csv"
        ),
    )
    parser.add_argument(
        "--hdfs-uri",
        default=os.environ.get("HDFS_URI", "hdfs://hdfs-namenode:9000"),
    )
    parser.add_argument(
        "--mode",
        choices=["append", "overwrite"],
        default="append",
    )
    parser.add_argument(
        "--reference-dir",
        default=os.environ.get("REFERENCE_DIR", "/workspace/project/data/reference"),
    )
    parser.add_argument(
        "--skip-reference",
        action="store_true",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = create_spark_session(
        app_name="TrafficAccidents-Bronze-CSVBulkLoader",
        hdfs_uri=args.hdfs_uri,
        shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "24")),
    )

    hdfs_root = args.hdfs_uri.rstrip("/")
    bronze_bulk_path = f"{hdfs_root}/data/accidents/bronze/bulk"

    raw_df = (
        spark.read.format("csv")
        .option("header", "true")
        .schema(RAW_KAGGLE_CSV_SCHEMA)
        .load(args.input_csv)
    )

    canonical_df = (
        raw_df.select(
            F.col("ID").alias("id"),
            F.col("Source").alias("source"),
            F.col("Severity").alias("severity"),
            F.col("Start_Time").alias("start_time"),
            F.col("End_Time").alias("end_time"),
            F.col("Start_Lat").alias("start_lat"),
            F.col("Start_Lng").alias("start_lng"),
            F.col("Distance(mi)").alias("distance_mi"),
            F.col("Street").alias("street"),
            F.coalesce(F.col("City"), F.lit("Unknown")).alias("city"),
            F.coalesce(F.col("County"), F.lit("Unknown")).alias("county"),
            F.upper(F.trim(F.col("State"))).alias("state"),
            F.col("Zipcode").alias("zipcode"),
            F.col("Timezone").alias("timezone"),
            F.col("Temperature(F)").alias("temperature_f"),
            F.col("Humidity(%)").alias("humidity_pct"),
            F.col("Pressure(in)").alias("pressure_in"),
            F.col("Visibility(mi)").alias("visibility_mi"),
            F.col("Wind_Speed(mph)").alias("wind_speed_mph"),
            F.col("Precipitation(in)").alias("precipitation_in"),
            F.coalesce(F.col("Weather_Condition"), F.lit("Unknown")).alias("weather_condition"),
            F.coalesce(F.col("Junction"), F.lit(False)).alias("junction"),
            F.coalesce(F.col("Traffic_Signal"), F.lit(False)).alias("traffic_signal"),
            F.coalesce(F.col("Crossing"), F.lit(False)).alias("crossing"),
            F.coalesce(F.col("Sunrise_Sunset"), F.lit("Unknown")).alias("sunrise_sunset"),
        )
        .filter(
            F.col("id").isNotNull()
            & (F.length(F.col("state")) == 2)
            & F.col("start_time").isNotNull()
            & F.col("severity").between(1, 4)
        )
        .withColumn("event_ts", parse_timestamp_col(F.col("start_time")))
        .filter(F.col("event_ts").isNotNull())
        .withColumn("ingested_at", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("year_month", F.date_format(F.col("event_date"), "yyyy-MM"))
        .dropDuplicates(["id"])
    )

    (
        canonical_df.repartition(F.col("year_month"))
        .write.mode(args.mode)
        .option("compression", "snappy")
        .partitionBy("year_month")
        .parquet(bronze_bulk_path)
    )
    total_bronze_rows = spark.read.parquet(bronze_bulk_path).count()
    print(
        f"[csv_bulk_to_hdfs] Wrote canonical records (mode={args.mode}) to {bronze_bulk_path}; "
        f"total Bronze bulk rows={total_bronze_rows}"
    )

    if not args.skip_reference and args.reference_dir:
        for fname in ("us_states_dim.csv", "weather_severity_dim.csv"):
            local_ref = os.path.join(args.reference_dir, fname)
            if os.path.isfile(local_ref):
                ref_df = spark.read.option("header", "true").csv(f"file://{local_ref}")
                target_ref = f"{hdfs_root}/data/reference/{fname.replace('.csv', '')}"
                ref_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(target_ref)
                print(f"[csv_bulk_to_hdfs] Synced reference table -> {target_ref}")

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
