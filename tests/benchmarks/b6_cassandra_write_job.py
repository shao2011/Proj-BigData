"""Spark job for B6 Cassandra tunable consistency & RF write/read benchmark."""

import argparse
import json
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--keyspace", required=True)
    p.add_argument("--table", default="bench_events")
    p.add_argument("--consistency", required=True, choices=["LOCAL_ONE", "LOCAL_QUORUM"])
    p.add_argument("--limit-rows", type=int, default=500000)
    p.add_argument("--out-json", required=True)
    args = p.parse_args()

    spark = (
        SparkSession.builder.appName(f"B6-Cass-{args.keyspace}-{args.consistency}")
        .config("spark.hadoop.fs.defaultFS", "hdfs://hdfs-namenode:9000")
        .config("spark.cassandra.connection.host", "cassandra")
        .config("spark.cassandra.connection.port", "9042")
        .config("spark.cassandra.output.consistency.level", args.consistency)
        .config("spark.cassandra.input.consistency.level", args.consistency)
        .config("spark.sql.shuffle.partitions", "32")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    bronze_path = "hdfs://hdfs-namenode:9000/data/accidents/bronze"
    df = (
        spark.read.option("basePath", bronze_path).parquet(f"{bronze_path}/year_month=*")
        .filter(F.col("year_month").isin("2022-09", "2022-10", "2022-11", "2022-12"))
        .select(
            F.to_date(F.col("event_date")).alias("event_date"),
            F.coalesce(F.col("state"), F.lit("CA")).alias("state"),
            F.coalesce(F.col("city"), F.lit("Unknown")).alias("city"),
            F.col("id"),
            F.coalesce(F.col("severity"), F.lit(2)).cast("int").alias("severity"),
            (F.coalesce(F.col("severity"), F.lit(2)) * F.lit(15.0)).cast("double").alias("risk_index"),
        )
        .filter(F.col("id").isNotNull() & F.col("event_date").isNotNull())
        .limit(args.limit_rows)
        .cache()
    )
    row_count = df.count()

    write_ok = True
    write_err = ""
    t0 = time.time()
    try:
        (
            df.write.format("org.apache.spark.sql.cassandra")
            .options(keyspace=args.keyspace, table=args.table)
            .mode("append")
            .save()
        )
    except Exception as exc:
        write_ok = False
        write_err = f"{type(exc).__name__}: {str(exc)[:180]}"
    write_sec = round(time.time() - t0, 3)

    df.unpersist()
    res = {
        "keyspace": args.keyspace,
        "consistency": args.consistency,
        "rows_attempted": row_count,
        "write_ok": write_ok,
        "write_sec": write_sec,
        "rows_per_sec": round(row_count / write_sec, 1) if (write_ok and write_sec > 0) else 0.0,
        "write_err": write_err,
    }
    with open(args.out_json, "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2)
    print(f"[b6_job] {json.dumps(res)}", flush=True)
    spark.stop()
    return 0 if write_ok else 0


if __name__ == "__main__":
    sys.exit(main())
