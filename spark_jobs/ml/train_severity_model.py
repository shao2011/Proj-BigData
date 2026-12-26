"""Spark MLlib Pipeline: Train RandomForest / GBT Classifier for High-Severity Accidents.

Predicts whether a traffic accident is high-severity (Severity >= 3 -> label=1.0)
using weather, temporal, road infrastructure, and state features. Saves the trained
PipelineModel to HDFS and writes evaluation metrics + top feature importances
to Cassandra for visualization in Apache Superset.
"""

import argparse
import datetime
import os
import sys
import time
from typing import Dict, List, Tuple

_SPARK_JOBS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _SPARK_JOBS_ROOT not in sys.path:
    sys.path.insert(0, _SPARK_JOBS_ROOT)

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.logic import clean_feature_name
from common.transformations import (
    clean_and_enrich_df,
    create_spark_session,
    read_bronze_df,
    write_df_to_cassandra,
)

NUMERIC_COLS = [
    "event_hour",
    "day_of_week",
    "temperature_f",
    "humidity_pct",
    "pressure_in",
    "visibility_mi",
    "wind_speed_mph",
    "precipitation_in",
    "distance_mi",
    "hazard_score",
    "junction_num",
    "traffic_signal_num",
    "crossing_num",
    "is_weekend_num",
]

CATEGORICAL_COLS = ["weather_group", "time_slot", "sunrise_sunset", "state"]


def parse_args():
    parser = argparse.ArgumentParser(description="Train Spark MLlib Severity Risk Model")
    parser.add_argument(
        "--hdfs-uri",
        default=os.environ.get("HDFS_URI", "hdfs://hdfs-namenode:9000"),
    )
    parser.add_argument("--silver-path", default="")
    parser.add_argument("--bronze-path", default="")
    parser.add_argument("--model-out", default="")
    parser.add_argument(
        "--cassandra-host",
        default=os.environ.get("CASSANDRA_HOST", "cassandra"),
    )
    parser.add_argument(
        "--cassandra-keyspace",
        default=os.environ.get("CASSANDRA_KEYSPACE", "traffic_accidents"),
    )
    parser.add_argument("--algorithm", choices=["rf", "gbt"], default="rf")
    parser.add_argument("--num-trees", type=int, default=50)
    parser.add_argument("--max-iter", type=int, default=50)
    parser.add_argument("--max-depth", type=int, default=8)
    parser.add_argument("--use-class-weights", action="store_true")
    parser.add_argument("--threshold", type=float, default=0.5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--skip-cassandra", action="store_true")
    return parser.parse_args()


def prepare_ml_features_df(df: DataFrame) -> DataFrame:
    """Standardize numeric & categorical inputs required by the ML Pipeline."""
    prepared = (
        df.withColumn("junction_num", F.when(F.col("junction") == True, 1.0).otherwise(0.0))
        .withColumn("traffic_signal_num", F.when(F.col("traffic_signal") == True, 1.0).otherwise(0.0))
        .withColumn("crossing_num", F.when(F.col("crossing") == True, 1.0).otherwise(0.0))
        .withColumn("is_weekend_num", F.when(F.col("is_weekend") == True, 1.0).otherwise(0.0))
        .withColumn(
            "sunrise_sunset",
            F.coalesce(F.nullif(F.trim(F.col("sunrise_sunset")), F.lit("")), F.lit("Unknown")),
        )
        .withColumn(
            "weather_group",
            F.coalesce(F.nullif(F.trim(F.col("weather_group")), F.lit("")), F.lit("Other")),
        )
        .withColumn(
            "time_slot",
            F.coalesce(F.nullif(F.trim(F.col("time_slot")), F.lit("")), F.lit("Unknown")),
        )
        .withColumn(
            "state",
            F.coalesce(F.nullif(F.trim(F.col("state")), F.lit("")), F.lit("UNKNOWN")),
        )
    )
    for col_name in NUMERIC_COLS:
        prepared = prepared.withColumn(col_name, F.col(col_name).cast("double"))

    if "severity" in prepared.columns:
        prepared = prepared.withColumn(
            "label", F.when(F.col("severity") >= 3, 1.0).otherwise(0.0)
        )
    return prepared


def _load_input_df(spark, silver_path: str, bronze_path: str) -> DataFrame:
    try:
        df = spark.read.parquet(silver_path)
        if not df.head(1):
            raise ValueError("Empty silver table")
        print(f"[train_severity_model] Loaded Silver dataset from {silver_path}")
        return df
    except Exception:
        print(f"[train_severity_model] Falling back to Bronze dataset at {bronze_path}")
        bronze_df = read_bronze_df(spark, bronze_path)
        return clean_and_enrich_df(bronze_df).dropDuplicates(["id"])


def _extract_feature_importances(
    predictions_df: DataFrame, rf_model, top_k: int = 15
) -> List[Tuple[int, str, float]]:
    """Map Spark VectorAssembler metadata indices back to human-readable feature names."""
    attrs_map: Dict[int, str] = {}
    meta = predictions_df.schema["features"].metadata.get("ml_attr", {}).get("attrs", {})
    for attr_group in ("numeric", "binary", "nominal"):
        for entry in meta.get(attr_group, []):
            attrs_map[int(entry["idx"])] = str(entry["name"])

    importances = rf_model.featureImportances.toArray().tolist()
    paired = [
        (clean_feature_name(attrs_map.get(idx, f"feature_{idx}")), float(score))
        for idx, score in enumerate(importances)
    ]
    paired.sort(key=lambda item: item[1], reverse=True)
    return [
        (rank, name, round(score, 6))
        for rank, (name, score) in enumerate(paired[:top_k], start=1)
    ]


def main() -> int:
    t0 = time.time()
    args = parse_args()
    hdfs_root = args.hdfs_uri.rstrip("/")
    silver_path = args.silver_path or f"{hdfs_root}/data/accidents/silver"
    bronze_path = args.bronze_path or f"{hdfs_root}/data/accidents/bronze"
    model_out = args.model_out or f"{hdfs_root}/models/severity_rf_model"

    shuffle_partitions = int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))
    spark = create_spark_session(
        app_name="TrafficAccidents-ML-TrainSeverity",
        cassandra_host=None if args.skip_cassandra else args.cassandra_host,
        hdfs_uri=args.hdfs_uri,
        shuffle_partitions=shuffle_partitions,
    )

    base_df = _load_input_df(spark, silver_path, bronze_path)
    ml_df = (
        prepare_ml_features_df(base_df)
        .repartition(shuffle_partitions)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    total_rows = ml_df.count()
    if total_rows < 20:
        print(f"[train_severity_model] Insufficient rows ({total_rows}) to train. Exiting.")
        ml_df.unpersist()
        spark.stop()
        return 0

    # Guard Imputer against any column that is 100% NULL in a small sample
    non_null_counts = ml_df.select(
        [F.count(F.col(c)).alias(c) for c in NUMERIC_COLS]
    ).collect()[0]
    imputable_cols = [c for c in NUMERIC_COLS if non_null_counts[c] > 0]
    all_null_cols = [c for c in NUMERIC_COLS if non_null_counts[c] == 0]
    for c in all_null_cols:
        ml_df = ml_df.withColumn(c, F.lit(0.0))

    stages = []
    imputed_outputs = []
    if imputable_cols:
        imputed_outputs = [f"{c}_imp" for c in imputable_cols]
        stages.append(
            Imputer(
                strategy="median",
                inputCols=imputable_cols,
                outputCols=imputed_outputs,
            )
        )
    numeric_feature_cols = imputed_outputs + all_null_cols

    ohe_input_cols = []
    ohe_output_cols = []
    for cat in CATEGORICAL_COLS:
        idx_col = f"{cat}_idx"
        vec_col = f"{cat}_ohe"
        stages.append(StringIndexer(inputCol=cat, outputCol=idx_col, handleInvalid="keep"))
        ohe_input_cols.append(idx_col)
        ohe_output_cols.append(vec_col)

    stages.append(
        OneHotEncoder(
            inputCols=ohe_input_cols,
            outputCols=ohe_output_cols,
            handleInvalid="keep",
        )
    )
    stages.append(
        VectorAssembler(
            inputCols=numeric_feature_cols + ohe_output_cols,
            outputCol="features",
            handleInvalid="keep",
        )
    )
    train_df, test_df = ml_df.randomSplit([0.8, 0.2], seed=args.seed)
    train_count = train_df.count()
    test_count = test_df.count()

    weight_col = None
    if args.use_class_weights:
        pos_cnt = train_df.filter(F.col("label") == 1.0).count()
        neg_cnt = max(train_count - pos_cnt, 1)
        pos_cnt = max(pos_cnt, 1)
        w_pos = float(train_count) / (2.0 * float(pos_cnt))
        w_neg = float(train_count) / (2.0 * float(neg_cnt))
        train_df = train_df.withColumn(
            "class_weight",
            F.when(F.col("label") == 1.0, F.lit(w_pos)).otherwise(F.lit(w_neg)),
        )
        weight_col = "class_weight"
        print(f"[train_severity_model] Enabled class weights: w_pos={round(w_pos, 4)}, w_neg={round(w_neg, 4)}")

    if args.algorithm == "gbt":
        gbt_kwargs = dict(
            featuresCol="features",
            labelCol="label",
            maxIter=args.max_iter,
            maxDepth=args.max_depth,
            seed=args.seed,
        )
        if weight_col:
            gbt_kwargs["weightCol"] = weight_col
        classifier = GBTClassifier(**gbt_kwargs)
        model_name = "gbt_high_severity"
        reported_trees = int(args.max_iter)
    else:
        rf_kwargs = dict(
            featuresCol="features",
            labelCol="label",
            numTrees=args.num_trees,
            maxDepth=args.max_depth,
            seed=args.seed,
        )
        if weight_col:
            rf_kwargs["weightCol"] = weight_col
        if args.threshold != 0.5:
            rf_kwargs["thresholds"] = [1.0 - args.threshold, args.threshold]
        classifier = RandomForestClassifier(**rf_kwargs)
        model_name = "random_forest_high_severity"
        reported_trees = int(args.num_trees)

    stages.append(classifier)
    pipeline = Pipeline(stages=stages)
    model = pipeline.fit(train_df)
    predictions = model.transform(test_df)

    distinct_labels = predictions.select("label").distinct().count()
    if distinct_labels >= 2:
        roc_eval = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")
        pr_eval = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
        auc_roc = round(float(roc_eval.evaluate(predictions)), 4)
        auc_pr = round(float(pr_eval.evaluate(predictions)), 4)
    else:
        auc_roc = 0.0
        auc_pr = 0.0

    acc_eval = MulticlassClassificationEvaluator(labelCol="label", metricName="accuracy")
    f1_eval = MulticlassClassificationEvaluator(labelCol="label", metricName="f1")
    accuracy = round(float(acc_eval.evaluate(predictions)), 4)
    f1_score = round(float(f1_eval.evaluate(predictions)), 4)

    if distinct_labels >= 2:
        pos_prec_eval = MulticlassClassificationEvaluator(
            labelCol="label", metricName="precisionByLabel", metricLabel=1.0
        )
        pos_rec_eval = MulticlassClassificationEvaluator(
            labelCol="label", metricName="recallByLabel", metricLabel=1.0
        )
        pos_f1_eval = MulticlassClassificationEvaluator(
            labelCol="label", metricName="fMeasureByLabel", metricLabel=1.0
        )
        pos_prec = round(float(pos_prec_eval.evaluate(predictions)), 4)
        pos_rec = round(float(pos_rec_eval.evaluate(predictions)), 4)
        pos_f1 = round(float(pos_f1_eval.evaluate(predictions)), 4)
    else:
        pos_prec = 0.0
        pos_rec = 0.0
        pos_f1 = 0.0

    model.write().overwrite().save(model_out)
    run_id = datetime.datetime.utcnow().strftime("run_%Y%m%d_%H%M%S")
    elapsed = round(time.time() - t0, 3)

    print(
        f"[train_severity_model] algo={args.algorithm} run_id={run_id} train={train_count} test={test_count} "
        f"auc_roc={auc_roc} auc_pr={auc_pr} accuracy={accuracy} f1={f1_score} "
        f"pos_prec={pos_prec} pos_rec={pos_rec} pos_f1={pos_f1} duration_sec={elapsed} -> {model_out}"
    )

    clf_model = model.stages[-1]
    top_features = _extract_feature_importances(predictions, clf_model, top_k=15)

    if not args.skip_cassandra:
        ks = args.cassandra_keyspace
        metrics_df = spark.createDataFrame(
            [
                (
                    model_name,
                    run_id,
                    int(train_count),
                    int(test_count),
                    float(auc_roc),
                    float(auc_pr),
                    float(accuracy),
                    float(f1_score),
                    float(pos_f1),
                    reported_trees,
                    int(args.max_depth),
                )
            ],
            schema=(
                "model_name STRING, run_id STRING, train_rows BIGINT, test_rows BIGINT, "
                "auc_roc DOUBLE, auc_pr DOUBLE, accuracy DOUBLE, f1_score DOUBLE, pos_f1 DOUBLE, "
                "num_trees INT, max_depth INT"
            ),
        ).withColumn("trained_at", F.current_timestamp())
        write_df_to_cassandra(metrics_df, ks, "ml_model_metrics")

        fi_rows = [
            (model_name, run_id, int(rank), fname, float(imp))
            for rank, fname, imp in top_features
        ]
        fi_df = spark.createDataFrame(
            fi_rows,
            schema="model_name STRING, run_id STRING, feature_rank INT, feature_name STRING, importance DOUBLE",
        )
        write_df_to_cassandra(fi_df, ks, "ml_feature_importance")
        print(f"[train_severity_model] Saved metrics & top-{len(fi_rows)} feature importances to Cassandra")

    ml_df.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
