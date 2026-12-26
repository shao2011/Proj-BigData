"""Spark job for B2 HDFS Partition Pruning, Predicate Pushdown & Parquet Codec."""

import argparse
import json
import re
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def _extract_filter(plan_str: str, key: str) -> str:
    m = re.search(rf"{key}:\s*\[([^\]]*)\]", plan_str)
    return m.group(1).strip() if m else ""


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--task", required=True, choices=["pruning", "codec"])
    p.add_argument("--codec", default="snappy")
    p.add_argument("--out-json", required=True)
    args = p.parse_args()

    spark = (
        SparkSession.builder.appName(f"B2-HDFS-{args.task}-{args.codec}")
        .config("spark.hadoop.fs.defaultFS", "hdfs://hdfs-namenode:9000")
        .config("spark.hadoop.dfs.replication", "2")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file:///tmp/spark-events")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    app_id = spark.sparkContext.applicationId
    bronze_path = "hdfs://hdfs-namenode:9000/data/accidents/bronze"

    if args.task == "pruning":
        queries = [
            ("full_scan_87m", None),
            ("prune_1_month", F.col("year_month") == "2022-09"),
            ("prune_1_month_1_state", (F.col("year_month") == "2022-09") & (F.col("state") == "CA")),
            ("filter_event_date_only", (F.col("event_date") >= "2022-09-01") & (F.col("event_date") <= "2022-09-30")),
        ]
        results = []
        # Warmup metadata cache lightly with schema read (bypass _spark_metadata via basePath + glob)
        _ = spark.read.option("basePath", bronze_path).parquet(f"{bronze_path}/year_month=*").schema
        for name, cond in queries:
            spark.catalog.clearCache()
            df = spark.read.option("basePath", bronze_path).parquet(f"{bronze_path}/year_month=*")
            if cond is not None:
                df = df.filter(cond)
            plan_str = df._jdf.queryExecution().executedPlan().toString()
            part_filters = _extract_filter(plan_str, "PartitionFilters")
            push_filters = _extract_filter(plan_str, "PushedFilters")
            files_count = len(df.inputFiles())

            # Measure clean scan + aggregate
            t0 = time.time()
            row = df.agg(
                F.count("*").alias("cnt"),
                F.avg("severity").alias("avg_sev"),
                F.avg("distance_mi").alias("avg_dist"),
            ).collect()[0]
            read_sec = round(time.time() - t0, 3)

            results.append({
                "scenario": name,
                "app_id": app_id,
                "files_scanned": files_count,
                "rows_matched": int(row["cnt"]),
                "read_sec": read_sec,
                "partition_filters": part_filters,
                "pushed_filters": push_filters,
            })
            print(f"[b2_pruning] {name}: files={files_count} rows={row['cnt']} read={read_sec}s", flush=True)

        with open(args.out_json, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2)

    else:
        codec = args.codec
        out_path = f"hdfs://hdfs-namenode:9000/tmp/bench_codec_{codec}"
        src = (
            spark.read.option("basePath", bronze_path).parquet(f"{bronze_path}/year_month=*")
            .filter((F.col("year_month") >= "2022-01") & (F.col("year_month") <= "2022-12"))
        )
        t0 = time.time()
        (
            src.write.mode("overwrite")
            .option("compression", codec)
            .partitionBy("year_month")
            .parquet(out_path)
        )
        write_sec = round(time.time() - t0, 3)

        spark.catalog.clearCache()
        rd = spark.read.parquet(out_path)
        files_count = len(rd.inputFiles())
        t1 = time.time()
        row = rd.agg(
            F.count("*").alias("cnt"),
            F.avg("severity").alias("avg_sev"),
            F.avg("distance_mi").alias("avg_dist"),
            F.avg("temperature_f").alias("avg_temp"),
        ).collect()[0]
        read_sec = round(time.time() - t1, 3)

        res = {
            "codec": codec,
            "app_id": app_id,
            "files_written": files_count,
            "rows": int(row["cnt"]),
            "write_sec": write_sec,
            "read_sec": read_sec,
        }
        with open(args.out_json, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=2)
        print(f"[b2_codec] {json.dumps(res)}", flush=True)

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
