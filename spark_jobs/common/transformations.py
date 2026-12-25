"""Shared SparkSession factory, UDF wrappers, and enrichment transformations."""

import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from common.logic import (
    classify_time_slot,
    classify_weather_hazard,
    compute_risk_index,
    map_weather_group,
)

WEATHER_HAZARD_RETURN_TYPE = StructType([
    StructField("hazard_label", StringType(), False),
    StructField("hazard_score", IntegerType(), False),
])


@F.udf(returnType=StringType())
def weather_group_udf(weather_condition: Optional[str]) -> str:
    return map_weather_group(weather_condition)


@F.udf(returnType=WEATHER_HAZARD_RETURN_TYPE)
def weather_hazard_udf(
    weather_condition: Optional[str],
    visibility_mi: Optional[float],
    precipitation_in: Optional[float],
):
    label, score = classify_weather_hazard(weather_condition, visibility_mi, precipitation_in)
    return (label, score)


@F.udf(returnType=StringType())
def time_slot_udf(hour: Optional[int], is_weekend: Optional[bool]) -> str:
    return classify_time_slot(hour, bool(is_weekend))


@F.udf(returnType=DoubleType())
def risk_index_udf(
    severity: Optional[int],
    duration_min: Optional[float],
    distance_mi: Optional[float],
    hazard_score: Optional[int],
) -> float:
    return compute_risk_index(severity, duration_min, distance_mi, hazard_score)


def create_spark_session(
    app_name: str,
    cassandra_host: Optional[str] = None,
    hdfs_uri: Optional[str] = None,
    shuffle_partitions: int = 12,
    enable_event_log: bool = True,
) -> SparkSession:
    """Create a SparkSession configured for cluster execution (never hardcodes local[*])."""
    builder = SparkSession.builder.appName(app_name)

    builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    builder = builder.config("spark.sql.adaptive.enabled", "true")
    builder = builder.config("spark.sql.adaptive.skewJoin.enabled", "true")
    builder = builder.config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    builder = builder.config("spark.sql.session.timeZone", "UTC")
    builder = builder.config(
        "spark.sql.sources.partitionOverwriteMode", "dynamic"
    )

    if cassandra_host:
        builder = builder.config("spark.cassandra.connection.host", cassandra_host)
        builder = builder.config(
            "spark.cassandra.connection.port",
            os.environ.get("CASSANDRA_PORT", "9042"),
        )
        builder = builder.config("spark.cassandra.output.consistency.level", "LOCAL_ONE")
        builder = builder.config("spark.cassandra.input.consistency.level", "LOCAL_ONE")

    if hdfs_uri:
        builder = builder.config("spark.hadoop.fs.defaultFS", hdfs_uri)
        builder = builder.config(
            "spark.hadoop.dfs.replication",
            os.environ.get("HDFS_REPLICATION", "2"),
        )

    event_log_dir = os.environ.get("SPARK_EVENT_LOG_DIR", "")
    if enable_event_log and event_log_dir:
        builder = builder.config("spark.eventLog.enabled", "true")
        builder = builder.config("spark.eventLog.dir", event_log_dir)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def parse_timestamp_col(col_expr):
    """Parse timestamp strings safely in Spark 3.5+, stripping fractional seconds/TZ."""
    normalized = F.regexp_replace(
        F.regexp_replace(F.trim(col_expr), r"T", " "),
        r"(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$",
        "",
    )
    return F.to_timestamp(normalized, "yyyy-MM-dd HH:mm:ss")


def clean_and_enrich_df(df: DataFrame) -> DataFrame:
    """Apply standardized cleaning, timestamp parsing, and UDF feature enrichment."""
    parsed = (
        df.withColumn("start_ts", parse_timestamp_col(F.col("start_time")))
        .withColumn("end_ts", parse_timestamp_col(F.col("end_time")))
        .withColumn(
            "event_ts",
            F.coalesce(
                parse_timestamp_col(F.col("event_ts")),
                F.col("start_ts"),
                F.current_timestamp(),
            ),
        )
        .filter(
            F.col("id").isNotNull()
            & F.col("state").isNotNull()
            & F.col("start_ts").isNotNull()
            & F.col("severity").between(1, 4)
        )
    )

    cleaned = (
        parsed.withColumn("state", F.upper(F.trim(F.col("state"))))
        .withColumn("city", F.coalesce(F.nullif(F.trim(F.col("city")), F.lit("")), F.lit("Unknown")))
        .withColumn("county", F.coalesce(F.nullif(F.trim(F.col("county")), F.lit("")), F.lit("Unknown")))
        .withColumn(
            "weather_condition",
            F.coalesce(F.nullif(F.trim(F.col("weather_condition")), F.lit("")), F.lit("Unknown")),
        )
        .withColumn("distance_mi", F.coalesce(F.col("distance_mi"), F.lit(0.0)))
        .withColumn("junction", F.coalesce(F.col("junction"), F.lit(False)))
        .withColumn("traffic_signal", F.coalesce(F.col("traffic_signal"), F.lit(False)))
        .withColumn("crossing", F.coalesce(F.col("crossing"), F.lit(False)))
        .withColumn(
            "raw_duration_min",
            (F.unix_timestamp(F.col("end_ts")) - F.unix_timestamp(F.col("start_ts"))) / F.lit(60.0),
        )
        .withColumn(
            "duration_min",
            F.when(F.col("raw_duration_min").isNull(), F.lit(30.0))
            .when(F.col("raw_duration_min") < 0.0, F.lit(0.0))
            .when(F.col("raw_duration_min") > 1440.0, F.lit(1440.0))
            .otherwise(F.round(F.col("raw_duration_min"), 2)),
        )
        .drop("raw_duration_min")
        .withColumn("event_date", F.to_date(F.col("start_ts")))
        .withColumn("year_month", F.date_format(F.col("event_date"), "yyyy-MM"))
        .withColumn("event_hour", F.hour(F.col("start_ts")))
        .withColumn("day_of_week", F.dayofweek(F.col("start_ts")))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
        .withColumn("weather_group", weather_group_udf(F.col("weather_condition")))
        .withColumn(
            "weather_hazard_struct",
            weather_hazard_udf(
                F.col("weather_condition"),
                F.col("visibility_mi"),
                F.col("precipitation_in"),
            ),
        )
        .withColumn("weather_hazard_label", F.col("weather_hazard_struct.hazard_label"))
        .withColumn("hazard_score", F.col("weather_hazard_struct.hazard_score"))
        .drop("weather_hazard_struct")
        .withColumn("time_slot", time_slot_udf(F.col("event_hour"), F.col("is_weekend")))
        .withColumn(
            "risk_index",
            risk_index_udf(
                F.col("severity"),
                F.col("duration_min"),
                F.col("distance_mi"),
                F.col("hazard_score"),
            ),
        )
    )
    return cleaned


def write_df_to_cassandra(df: DataFrame, keyspace: str, table: str) -> None:
    """Idempotent upsert write to Cassandra using spark-cassandra-connector."""
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .options(table=table, keyspace=keyspace)
        .mode("append")
        .save()
    )
