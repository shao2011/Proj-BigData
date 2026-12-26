"""Unit tests for pure-Python transformation logic, producer normalization, and data amplifier."""

import csv
import os
import sys
import tempfile
import types
import unittest
from unittest.mock import MagicMock

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SPARK_JOBS_DIR = os.path.join(PROJECT_ROOT, "spark_jobs")
PRODUCER_DIR = os.path.join(PROJECT_ROOT, "producer")

for path in (SPARK_JOBS_DIR, PRODUCER_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

from common.logic import (
    classify_time_slot,
    classify_weather_hazard,
    clean_feature_name,
    compute_binary_classification_metrics,
    compute_risk_index,
    map_weather_group,
    normalize_raw_csv_row,
    validate_accident_record,
)
from data_amplifier import amplify_dataset
from producer import normalize_row as producer_normalize_row


class TestLogicModule(unittest.TestCase):
    def test_weather_group_mapping(self):
        self.assertEqual(map_weather_group("Light Rain"), "Rain")
        self.assertEqual(map_weather_group("Heavy Snow"), "Snow_Ice")
        self.assertEqual(map_weather_group("Mostly Cloud"), "Cloudy")
        self.assertEqual(map_weather_group("Fair"), "Clear")
        self.assertEqual(map_weather_group("Dense Fog"), "Fog_Visibility")
        self.assertEqual(map_weather_group("Thunderstorm"), "Storm_Wind")
        self.assertEqual(map_weather_group(""), "Other")

    def test_weather_hazard_classification(self):
        self.assertEqual(classify_weather_hazard("Fair", 10.0, 0.0), ("Low", 1))
        self.assertEqual(classify_weather_hazard("Light Rain", 8.0, 0.02), ("Moderate", 2))
        self.assertEqual(classify_weather_hazard("Fair", 2.0, 0.0), ("High", 3))
        self.assertEqual(classify_weather_hazard("Thunderstorm", 0.5, 0.5), ("Extreme", 4))

    def test_time_slot_classification(self):
        self.assertEqual(classify_time_slot(7, False), "Morning_Rush")
        self.assertEqual(classify_time_slot(13, False), "Midday")
        self.assertEqual(classify_time_slot(17, False), "Evening_Rush")
        self.assertEqual(classify_time_slot(23, False), "Night")
        self.assertEqual(classify_time_slot(11, True), "Weekend_Day")
        self.assertEqual(classify_time_slot(22, True), "Weekend_Night")
        self.assertEqual(classify_time_slot(None, False), "Unknown")

    def test_compute_risk_index_bounds(self):
        low = compute_risk_index(1, 0.0, 0.0, 1)
        high = compute_risk_index(4, 500.0, 50.0, 4)
        self.assertGreaterEqual(low, 0.0)
        self.assertLessEqual(high, 100.0)
        self.assertGreater(high, low)
        self.assertEqual(high, 100.0)

    def test_validate_accident_record(self):
        valid = {"id": "A-1", "state": "CA", "start_time": "2022-09-06 10:00:00", "severity": 3}
        self.assertEqual(validate_accident_record(valid), (True, "ok"))

        bad_state = dict(valid, state="CAL")
        self.assertEqual(validate_accident_record(bad_state), (False, "invalid_state"))

        bad_sev = dict(valid, severity=9)
        self.assertEqual(validate_accident_record(bad_sev), (False, "invalid_severity"))

        bad_lat = dict(valid, start_lat=120.0)
        self.assertEqual(validate_accident_record(bad_lat), (False, "invalid_lat"))

    def test_normalize_raw_csv_row(self):
        sample_csv = os.path.join(PROJECT_ROOT, "data", "sample", "sample10.csv")
        with open(sample_csv, "r", encoding="utf-8") as handle:
            first_row = next(csv.DictReader(handle))

        norm = normalize_raw_csv_row(first_row)
        self.assertEqual(norm["id"], "A-1")
        self.assertEqual(norm["state"], "OH")
        self.assertEqual(norm["severity"], 3)
        self.assertIsInstance(norm["junction"], bool)
        self.assertEqual(validate_accident_record(norm), (True, "ok"))

        prod = producer_normalize_row(first_row, "2026-01-01 00:00:00")
        self.assertEqual(prod["id"], "A-1")
        self.assertEqual(prod["event_ts"], "2026-01-01 00:00:00")

    def test_compute_binary_classification_metrics(self):
        acc, prec, rec, f1 = compute_binary_classification_metrics(40, 10, 45, 5)
        self.assertEqual(acc, 0.85)
        self.assertEqual(prec, 0.8)
        self.assertEqual(rec, 0.8889)
        self.assertEqual(f1, 0.8421)
        self.assertEqual(compute_binary_classification_metrics(0, 0, 0, 0), (0.0, 0.0, 0.0, 0.0))

    def test_clean_feature_name(self):
        self.assertEqual(clean_feature_name("pressure_in_imp"), "pressure_in")
        self.assertEqual(clean_feature_name("junction_num_imp"), "junction")
        self.assertEqual(clean_feature_name("traffic_signal_num"), "traffic_signal")
        self.assertEqual(clean_feature_name("state_ohe_CA"), "state = CA")
        self.assertEqual(clean_feature_name("time_slot_ohe_Morning_Rush"), "time_slot = Morning_Rush")
        self.assertEqual(clean_feature_name("distance_mi"), "distance_mi")


class TestDataAmplifier(unittest.TestCase):
    def test_amplify_preserves_46_columns_and_unique_ids(self):
        sample_csv = os.path.join(PROJECT_ROOT, "data", "sample", "sample10.csv")
        with tempfile.TemporaryDirectory() as tmpdir:
            out_csv = os.path.join(tmpdir, "amp.csv")
            written = amplify_dataset(sample_csv, out_csv, multiplier=3, days=5, seed=7)
            self.assertEqual(written, 33)

            with open(out_csv, "r", encoding="utf-8") as handle:
                reader = csv.DictReader(handle)
                self.assertEqual(len(reader.fieldnames), 46)
                rows = list(reader)
                self.assertEqual(len(rows), 33)
                ids = [r["ID"] for r in rows]
                self.assertEqual(len(set(ids)), 33)


def _load_transformations_with_mock_pyspark():
    """Import common.transformations on hosts without pyspark using lightweight stubs."""
    injected = {}
    if "pyspark" not in sys.modules:
        pyspark_mod = types.ModuleType("pyspark")
        sql_mod = types.ModuleType("pyspark.sql")
        types_mod = types.ModuleType("pyspark.sql.types")
        funcs_mod = types.ModuleType("pyspark.sql.functions")

        sql_mod.DataFrame = object
        sql_mod.SparkSession = object
        funcs_mod.udf = lambda returnType=None: (lambda fn: fn)
        funcs_mod.col = lambda name: ("col", name)
        funcs_mod.lit = lambda val: ("lit", val)

        for tname in ("DoubleType", "IntegerType", "StringType", "StructField", "StructType"):
            setattr(types_mod, tname, MagicMock())

        sql_mod.functions = funcs_mod
        sql_mod.types = types_mod
        pyspark_mod.sql = sql_mod

        for name, mod in (
            ("pyspark", pyspark_mod),
            ("pyspark.sql", sql_mod),
            ("pyspark.sql.types", types_mod),
            ("pyspark.sql.functions", funcs_mod),
        ):
            injected[name] = mod
            sys.modules[name] = mod

    try:
        sys.modules.pop("common.transformations", None)
        import common.transformations as trans_mod
        return trans_mod
    finally:
        # Leave stubs only during import if needed; restore clean sys.modules afterwards
        for name in injected:
            sys.modules.pop(name, None)


class _FakeCol:
    def __init__(self, name):
        self.name = name

    def __ge__(self, other):
        return (self.name, ">=", other)

    def __le__(self, other):
        return (self.name, "<=", other)

    def isin(self, values):
        return (self.name, "IN", tuple(values))


class _FakeDF:
    def __init__(self, name, columns):
        self.name = name
        self.columns = list(columns)
        self.filters = []
        self.unions = []

    def filter(self, cond):
        self.filters.append(cond)
        return self

    def unionByName(self, other, allowMissingColumns=False):
        self.unions.append((other.name, allowMissingColumns))
        return self


class TestReadBronzeDf(unittest.TestCase):
    def setUp(self):
        self.trans = _load_transformations_with_mock_pyspark()
        self.orig_F = self.trans.F
        self.trans.F = types.SimpleNamespace(
            col=lambda name: _FakeCol(name),
            lit=lambda val: val,
        )

    def tearDown(self):
        self.trans.F = self.orig_F

    def _make_spark(self, existing_paths, dir_entries, read_map):
        spark = MagicMock()
        fs = MagicMock()
        fs.exists.side_effect = lambda jpath: jpath.value in existing_paths
        fs.listStatus.side_effect = lambda jpath: dir_entries.get(jpath.value, [])

        class _FakePath:
            def __init__(self, p):
                self.value = p

            def getFileSystem(self, _hconf):
                return fs

        spark._jvm.org.apache.hadoop.fs.Path = _FakePath
        spark._jsc.hadoopConfiguration.return_value = object()

        def _fake_parquet(path):
            val = read_map[path]
            if isinstance(val, Exception):
                raise val
            return val

        spark.read.parquet.side_effect = _fake_parquet
        return spark

    def test_reads_both_bulk_and_stream_with_filters_pushed_per_branch(self):
        base = "hdfs://hdfs-namenode:9000/data/accidents/bronze"
        bulk_df = _FakeDF("bulk", ["id", "event_date", "year_month", "state"])
        stream_df = _FakeDF("stream", ["id", "event_date", "year_month", "state", "extra"])
        spark = self._make_spark(
            existing_paths={f"{base}/bulk", f"{base}/stream"},
            dir_entries={f"{base}/bulk": ["year_month=2022-09"], f"{base}/stream": ["_spark_metadata", "year_month=2026-12"]},
            read_map={f"{base}/bulk": bulk_df, f"{base}/stream": stream_df},
        )
        res = self.trans.read_bronze_df(
            spark, base, start_date="2022-09-01", end_date="2022-09-30", states="ca, tx"
        )
        self.assertIs(res, bulk_df)
        self.assertEqual(bulk_df.unions, [("stream", True)])
        expected_filters = [
            ("year_month", ">=", "2022-09"),
            ("event_date", ">=", "2022-09-01"),
            ("year_month", "<=", "2022-09"),
            ("event_date", "<=", "2022-09-30"),
            ("state", "IN", ("CA", "TX")),
        ]
        self.assertEqual(bulk_df.filters, expected_filters)
        self.assertEqual(stream_df.filters, expected_filters)

    def test_skips_empty_stream_branch(self):
        base = "hdfs://hdfs-namenode:9000/data/accidents/bronze"
        bulk_df = _FakeDF("bulk", ["id", "event_date", "year_month", "state"])
        spark = self._make_spark(
            existing_paths={f"{base}/bulk", f"{base}/stream"},
            dir_entries={f"{base}/bulk": ["year_month=2022-09"], f"{base}/stream": ["_spark_metadata"]},
            read_map={f"{base}/bulk": bulk_df, f"{base}/stream": RuntimeError("Unable to infer schema for Parquet")},
        )
        res = self.trans.read_bronze_df(spark, base)
        self.assertIs(res, bulk_df)
        self.assertEqual(bulk_df.unions, [])

    def test_stream_only_branch(self):
        base = "hdfs://hdfs-namenode:9000/data/accidents/bronze"
        stream_df = _FakeDF("stream", ["id", "event_date", "year_month", "state"])
        spark = self._make_spark(
            existing_paths={f"{base}/stream"},
            dir_entries={f"{base}/stream": ["year_month=2026-12"]},
            read_map={f"{base}/stream": stream_df},
        )
        res = self.trans.read_bronze_df(spark, base)
        self.assertIs(res, stream_df)

    def test_legacy_fallback_when_no_bulk_or_stream_subdirs(self):
        base = "hdfs://hdfs-namenode:9000/data/accidents/bronze"
        legacy_df = _FakeDF("legacy", ["id", "event_date", "year_month", "state"])
        spark = self._make_spark(
            existing_paths={base},
            dir_entries={},
            read_map={base: legacy_df},
        )
        res = self.trans.read_bronze_df(spark, base, states=["ca"])
        self.assertIs(res, legacy_df)
        self.assertEqual(legacy_df.filters, [("state", "IN", ("CA",))])


if __name__ == "__main__":
    unittest.main()
