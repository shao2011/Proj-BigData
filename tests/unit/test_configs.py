"""Cross-file configuration, schema, topic, and architecture consistency tests."""

import csv
import glob
import json
import os
import re
import unittest
import zipfile

import yaml

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


class TestProjectConsistency(unittest.TestCase):
    def test_all_yaml_files_parse_cleanly(self):
        yaml_files = glob.glob(os.path.join(PROJECT_ROOT, "k8s", "**", "*.yaml"), recursive=True)
        yaml_files += glob.glob(
            os.path.join(PROJECT_ROOT, "docker-compose", "*.yml"), recursive=False
        )
        self.assertGreaterEqual(len(yaml_files), 10)
        for path in yaml_files:
            with open(path, "r", encoding="utf-8") as handle:
                docs = list(yaml.safe_load_all(handle))
                self.assertTrue(any(d is not None for d in docs), f"Empty YAML: {path}")

    def test_cassandra_schema_covers_all_spark_trino_superset_tables(self):
        schema_path = os.path.join(PROJECT_ROOT, "cassandra", "schema.cql")
        with open(schema_path, "r", encoding="utf-8") as handle:
            cql = handle.read()

        defined_tables = set(
            re.findall(r"CREATE TABLE IF NOT EXISTS\s+([a-z0-9_]+)", cql, flags=re.IGNORECASE)
        )
        expected_tables = {
            "rt_accidents_by_window",
            "rt_severity_by_window",
            "rt_weather_by_window",
            "rt_state_hotspots",
            "rt_anomaly_alerts",
            "batch_state_risk_summary",
            "batch_city_hotspots",
            "batch_hourly_trends",
            "batch_severity_pivot",
            "batch_road_feature_impact",
            "batch_anomaly_events",
            "batch_metadata",
            "ml_model_metrics",
            "ml_feature_importance",
        }
        self.assertEqual(len(defined_tables), 14)
        self.assertEqual(defined_tables, expected_tables)

        # Verify Trino queries only reference defined tables
        trino_sql_path = os.path.join(PROJECT_ROOT, "trino", "lambda_views.sql")
        with open(trino_sql_path, "r", encoding="utf-8") as handle:
            trino_sql = handle.read()
        trino_refs = set(re.findall(r"cassandra\.traffic_accidents\.([a-z0-9_]+)", trino_sql))
        self.assertTrue(trino_refs.issubset(defined_tables), f"Unknown Trino tables: {trino_refs - defined_tables}")

        # Verify Superset dashboard datasets exist in Cassandra schema
        spec_path = os.path.join(PROJECT_ROOT, "superset", "dashboard_spec.json")
        with open(spec_path, "r", encoding="utf-8") as handle:
            spec = json.load(handle)
        superset_tables = {ds["table_name"] for ds in spec["datasets"]}
        self.assertTrue(
            superset_tables.issubset(defined_tables),
            f"Unknown Superset datasets: {superset_tables - defined_tables}",
        )

        # Verify every chart references a declared dataset and count is 13/13
        self.assertEqual(len(spec["datasets"]), 13)
        self.assertEqual(len(spec["charts"]), 13)
        for chart in spec["charts"]:
            self.assertIn(chart["dataset"], superset_tables)

        zip_path = os.path.join(PROJECT_ROOT, "superset", "dashboard_export.zip")
        self.assertTrue(os.path.isfile(zip_path), "Missing superset/dashboard_export.zip")
        with zipfile.ZipFile(zip_path, "r") as zf:
            self.assertIsNone(zf.testzip(), "Corrupted dashboard_export.zip")

    def test_v16_removed_and_updated_fields(self):
        forbidden = ("ml_state_risk_predictions", "alert_level", "alert_reason")
        files_to_check = (
            os.path.join(PROJECT_ROOT, "cassandra", "schema.cql"),
            os.path.join(PROJECT_ROOT, "spark_jobs", "streaming", "speed_layer.py"),
            os.path.join(PROJECT_ROOT, "trino", "lambda_views.sql"),
            os.path.join(PROJECT_ROOT, "superset", "dashboard_spec.json"),
        )
        for path in files_to_check:
            with open(path, "r", encoding="utf-8") as handle:
                content = handle.read()
            for token in forbidden:
                self.assertNotIn(token, content, f"Forbidden token '{token}' found in {path}")

        with open(os.path.join(PROJECT_ROOT, "cassandra", "schema.cql"), "r", encoding="utf-8") as h:
            cql = h.read()
        self.assertIn("sum_risk_index", cql)
        self.assertIn("pos_f1", cql)

        with open(os.path.join(PROJECT_ROOT, "spark_jobs", "streaming", "speed_layer.py"), "r", encoding="utf-8") as h:
            speed = h.read()
        self.assertIn("sum_risk_index", speed)
        self.assertIn("150 seconds", speed)

        with open(os.path.join(PROJECT_ROOT, "spark_jobs", "ml", "train_severity_model.py"), "r", encoding="utf-8") as h:
            ml_src = h.read()
        self.assertIn("pos_f1", ml_src)

    def test_no_local_master_or_drop_table_in_spark_jobs(self):
        py_files = glob.glob(os.path.join(PROJECT_ROOT, "spark_jobs", "**", "*.py"), recursive=True)
        self.assertGreaterEqual(len(py_files), 6)
        for path in py_files:
            with open(path, "r", encoding="utf-8") as handle:
                content = handle.read()
            self.assertNotIn('.master("local', content, f"Hardcoded local master in {path}")
            self.assertNotIn(".master('local", content, f"Hardcoded local master in {path}")
            self.assertNotIn("DROP TABLE", content.upper(), f"DROP TABLE found in {path}")

    def test_kafka_topics_are_consistent(self):
        files_to_check = [
            os.path.join(PROJECT_ROOT, "producer", "producer.py"),
            os.path.join(PROJECT_ROOT, "spark_jobs", "ingestion", "kafka_to_hdfs.py"),
            os.path.join(PROJECT_ROOT, "spark_jobs", "streaming", "speed_layer.py"),
            os.path.join(PROJECT_ROOT, "k8s", "01-configmaps.yaml"),
            os.path.join(PROJECT_ROOT, "k8s", "jobs", "kafka-topics-job.yaml"),
        ]
        for path in files_to_check:
            with open(path, "r", encoding="utf-8") as handle:
                content = handle.read()
            self.assertIn("traffic-accidents-raw", content, f"Missing canonical raw topic in {path}")

    def test_reference_dimensions_integrity(self):
        states_path = os.path.join(PROJECT_ROOT, "data", "reference", "us_states_dim.csv")
        with open(states_path, "r", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(len(rows), 51)
        codes = {r["state_code"] for r in rows}
        self.assertEqual(len(codes), 51)
        self.assertIn("CA", codes)
        self.assertIn("DC", codes)

        weather_path = os.path.join(PROJECT_ROOT, "data", "reference", "weather_severity_dim.csv")
        with open(weather_path, "r", encoding="utf-8") as handle:
            w_rows = list(csv.DictReader(handle))
        self.assertGreaterEqual(len(w_rows), 40)
        conds = {r["raw_condition"] for r in w_rows}
        for required in ("Fair", "Rain", "Snow", "Mostly Cloud"):
            self.assertIn(required, conds)

    def test_requirements_docs_and_scalable_compose(self):
        for doc_name in ("PROJECT_CONTEXT.md", "REQUIREMENTS.md", "CHANGELOG.md"):
            doc_path = os.path.join(PROJECT_ROOT, "docs", "requirements", doc_name)
            self.assertTrue(os.path.isfile(doc_path), f"Missing requirement doc: {doc_path}")

        compose_path = os.path.join(PROJECT_ROOT, "docker-compose", "docker-compose.yml")
        with open(compose_path, "r", encoding="utf-8") as handle:
            compose_data = yaml.safe_load(handle)
        services = compose_data["services"]
        self.assertIn("spark-worker", services)
        self.assertNotIn("container_name", services["spark-worker"])
        self.assertIn("cassandra-3", services)

    def test_design_docs_suite_present_and_legacy_removed(self):
        standards_doc = os.path.join(PROJECT_ROOT, "docs", "DOC_STANDARDS.md")
        self.assertTrue(os.path.isfile(standards_doc))
        self.assertGreater(os.path.getsize(standards_doc), 500)

        # Ensure legacy architecture docs are cleanly removed
        self.assertFalse(os.path.exists(os.path.join(PROJECT_ROOT, "docs", "ARCHITECTURE.md")))
        self.assertFalse(os.path.exists(os.path.join(PROJECT_ROOT, "docs", "architecture")))

        design_modules = (
            "01-ARCHITECTURE-HLD.md",
            "02-COMPONENT-DESIGN.md",
            "03-DETAILED-DATA-DESIGN.md",
            "04-DEPLOYMENT-AND-OPS.md",
            "05-ADRS.md",
            "06-BASELINE-AND-TUNING.md",
        )
        for fname in design_modules:
            fpath = os.path.join(PROJECT_ROOT, "docs", "design", fname)
            self.assertTrue(os.path.isfile(fpath), f"Missing design doc: {fpath}")
            self.assertGreater(os.path.getsize(fpath), 500, f"Design doc too short: {fpath}")

    def test_adr007_year_month_partitioning_consistency(self):
        adrs_path = os.path.join(PROJECT_ROOT, "docs", "design", "05-ADRS.md")
        with open(adrs_path, "r", encoding="utf-8") as handle:
            self.assertIn("ADR-007", handle.read())

        for rel_path in (
            os.path.join("spark_jobs", "ingestion", "csv_bulk_to_hdfs.py"),
            os.path.join("spark_jobs", "ingestion", "kafka_to_hdfs.py"),
            os.path.join("spark_jobs", "batch", "batch_layer.py"),
        ):
            fpath = os.path.join(PROJECT_ROOT, rel_path)
            with open(fpath, "r", encoding="utf-8") as handle:
                content = handle.read()
            self.assertIn('partitionBy("year_month")', content, f"Missing year_month partitionBy in {rel_path}")
            self.assertIsNone(
                re.search(r'(?<!Window)\.partitionBy\("event_date"', content),
                f"Legacy event_date DataFrameWriter partitionBy in {rel_path}",
            )

        trans_path = os.path.join(PROJECT_ROOT, "spark_jobs", "common", "transformations.py")
        with open(trans_path, "r", encoding="utf-8") as handle:
            self.assertIn("spark.hadoop.dfs.replication", handle.read())

    def test_adr009_bronze_bulk_stream_separation(self):
        adrs_path = os.path.join(PROJECT_ROOT, "docs", "design", "05-ADRS.md")
        with open(adrs_path, "r", encoding="utf-8") as handle:
            self.assertIn("ADR-009", handle.read())

        bulk_path = os.path.join(PROJECT_ROOT, "spark_jobs", "ingestion", "csv_bulk_to_hdfs.py")
        with open(bulk_path, "r", encoding="utf-8") as handle:
            self.assertIn("/data/accidents/bronze/bulk", handle.read())

        stream_path = os.path.join(PROJECT_ROOT, "spark_jobs", "ingestion", "kafka_to_hdfs.py")
        with open(stream_path, "r", encoding="utf-8") as handle:
            self.assertIn("/data/accidents/bronze/stream", handle.read())

        for rel_path in (
            os.path.join("spark_jobs", "common", "transformations.py"),
            os.path.join("spark_jobs", "batch", "batch_layer.py"),
            os.path.join("spark_jobs", "ml", "train_severity_model.py"),
        ):
            fpath = os.path.join(PROJECT_ROOT, rel_path)
            with open(fpath, "r", encoding="utf-8") as handle:
                self.assertIn("read_bronze_df", handle.read(), f"Missing read_bronze_df in {rel_path}")

        self.assertFalse(
            os.path.exists(os.path.join(PROJECT_ROOT, "docs", "HANDOVER_STEP3.md")),
            "Internal handover doc HANDOVER_STEP3.md should be removed",
        )


if __name__ == "__main__":
    unittest.main()
