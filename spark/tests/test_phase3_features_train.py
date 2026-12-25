import os
import json
import sys
import unittest
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from pyspark.sql import SparkSession, types as T
from pyspark.errors.exceptions.captured import PythonException

repo_root = Path(__file__).resolve().parents[2]
python_paths = [
    str(repo_root / "app"),
    str(repo_root / "spark" / "app"),
    os.environ.get("PYTHONPATH", ""),
]
os.environ["PYTHONPATH"] = os.pathsep.join(path for path in python_paths if path)
sys.path.insert(0, str(repo_root / "app"))
sys.path.insert(0, str(repo_root / "spark" / "app"))
import features
import quality
import train


def event(event_type, timestamp, **fields):
    value = {
        "event_type": event_type,
        "timestamp": timestamp,
        "region": "Boston",
    }
    value.update(fields)
    return json.dumps(value).encode("utf-8")


class Phase3Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("phase3-feature-training-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self, values):
        return self.spark.createDataFrame(
            [(value,) for value in values],
            T.StructType([T.StructField("value", T.BinaryType(), False)]),
        )

    def test_history_identity_dedup_and_feature_formulas(self):
        timestamp = "2026-10-27T01:15:00Z"
        symptom = event(
            "symptom_report",
            timestamp,
            patient_id="patient-1",
            severity="critical",
            suspected_pathogen="Zorbovian Sniffles",
            available_beds=7,
        )
        values = [
            symptom,
            symptom,
            event(
                "hospital_admission",
                "2026-10-27T01:20:00Z",
                admission_id="admit-1",
                severity="severe",
                suspected_pathogen="Zorbovian Sniffles",
                available_beds=5,
            ),
            event(
                "clinic_visit",
                "2026-10-27T01:30:00Z",
                visit_id="visit-1",
                available_beds=9,
            ),
            event(
                "emergency_incident",
                "2026-10-27T01:35:00Z",
                incident_id="incident-1",
                transported_to_hospital=True,
            ),
        ]
        prepared = features.prepare_events(self.raw(values), "history")
        self.assertEqual(prepared.count(), 4)
        symptom_id = (
            prepared.filter("event_type = 'symptom_report'")
            .select("event_id")
            .first()["event_id"]
        )
        self.assertEqual(
            symptom_id,
            '["symptom_report","patient-1","2026-10-27T01:15:00Z"]',
        )

        rows = features.compute_features(prepared, "history").collect()
        by_region = {row["region"]: row for row in rows}
        boston = by_region["Boston"]
        self.assertEqual(boston["symptom_report"], 1)
        self.assertEqual(boston["hospital_admission"], 1)
        self.assertEqual(boston["admissions_per_report"], 1.0)
        self.assertEqual(boston["min_beds"], 5.0)
        self.assertEqual(boston["avg_beds"], 7.0)
        self.assertEqual(boston["severe_share"], 1.0)
        self.assertEqual(boston["sniffles_share"], 1.0)
        self.assertEqual(boston["transported"], 1)
        self.assertEqual(by_region["Austin"]["symptom_report"], 0)
        self.assertIsNone(by_region["Austin"]["severe_share"])

    def test_live_cutoff_and_empty_hour_rows(self):
        records = self.raw(
            [
                event(
                    "vaccination",
                    "2026-11-10T00:29:59Z",
                    event_id='["vaccination","old"]',
                    vaccination_id="old",
                ),
                event(
                    "vaccination",
                    "2026-11-10T00:30:00Z",
                    event_id='["vaccination","new"]',
                    vaccination_id="new",
                ),
            ]
        )
        live = features.prepare_events(records, "live")
        self.assertEqual(live.count(), 1)
        rows = features.compute_features(
            live,
            "live",
            datetime(2026, 11, 10, 2),
            datetime(2026, 11, 10, 2),
        ).collect()
        self.assertEqual(len(rows), len(features.REGIONS))
        self.assertTrue(all(row["vaccination"] == 0 for row in rows))

    def test_requires_enriched_live_id_and_history_identity_fields(self):
        live_without_id = self.raw(
            [
                event(
                    "vaccination",
                    "2026-11-10T00:30:00Z",
                    vaccination_id="vax-1",
                )
            ]
        )
        with self.assertRaisesRegex(ValueError, "identity field"):
            features.prepare_events(live_without_id, "live")

        history_without_id_fields = self.raw(
            [event("vaccination", "2026-10-27T01:15:00Z")]
        )
        with self.assertRaisesRegex(PythonException, "vaccination_id"):
            features.prepare_events(history_without_id_fields, "history")

    def test_statuses_preserve_every_source_and_select_latest_batch_row(self):
        records = self.raw(
            [
                json.dumps(
                    {
                        "region": "Boston",
                        "hour": "2026-11-10T02:00:00Z",
                        "status": "WATCH",
                        "released_at": "2026-11-10T14:00:00Z",
                        "source": "ai",
                    }
                ).encode(),
                json.dumps(
                    {
                        "region": "Boston",
                        "hour": "2026-11-10T02:00:00Z",
                        "status": "ALERT",
                        "released_at": "2026-11-10T15:00:00Z",
                        "source": "staff",
                    }
                ).encode(),
            ]
        )
        prepared = features.prepare_statuses(records)
        statuses = prepared.collect()
        self.assertEqual(len(statuses), 2)
        self.assertEqual({row["source"] for row in statuses}, {"ai", "staff"})
        latest = features.latest_statuses(prepared).collect()
        prepared.unpersist()
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]["status"], "ALERT")
        self.assertEqual(latest[0]["source"], "staff")

    def test_statuses_allow_old_missing_source_and_reject_unknown_source(self):
        old_record = self.raw(
            [
                json.dumps(
                    {
                        "region": "Boston",
                        "hour": "2026-11-10T02:00:00Z",
                        "status": "WATCH",
                        "released_at": "2026-11-10T14:00:00Z",
                    }
                ).encode()
            ]
        )
        prepared_old_status = features.prepare_statuses(old_record)
        old_status = prepared_old_status.first()
        prepared_old_status.unpersist()
        self.assertIsNone(old_status["source"])

        invalid_record = self.raw(
            [
                json.dumps(
                    {
                        "region": "Boston",
                        "hour": "2026-11-10T02:00:00Z",
                        "status": "WATCH",
                        "released_at": "2026-11-10T14:00:00Z",
                        "source": "unverified",
                    }
                ).encode()
            ]
        )
        with self.assertRaisesRegex(ValueError, "outbreak status"):
            features.prepare_statuses(invalid_record)

    def test_run_logs_all_statuses_before_upserting_latest(self):
        all_statuses = Mock()
        latest = Mock()
        live = Mock()
        spark = Mock()
        with ExitStack() as stack:
            stack.enter_context(patch.object(features, "read_topic", return_value=Mock()))
            stack.enter_context(
                patch.object(features, "prepare_statuses", return_value=all_statuses)
            )
            write_log = stack.enter_context(patch.object(features, "write_status_log"))
            stack.enter_context(
                patch.object(features, "latest_statuses", return_value=latest)
            )
            write_latest = stack.enter_context(
                patch.object(features, "write_statuses")
            )
            stack.enter_context(
                patch.object(features, "read_live_events", return_value=live)
            )
            check_and_write = stack.enter_context(
                patch.object(features, "check_and_write_live")
            )
            features.run(
                spark,
                "hourly",
                "kafka:9092",
                "2026-11-10T02:00:00Z",
            )
        write_log.assert_called_once_with(all_statuses)
        write_latest.assert_called_once_with(latest)
        hour = datetime(2026, 11, 10, 2, tzinfo=timezone.utc)
        # The hourly batch is checked for data quality as it is written.
        check_and_write.assert_called_once_with(spark, "kafka:9092", live, hour, hour)
        all_statuses.unpersist.assert_called_once_with()
        live.unpersist.assert_called_once_with()

    def test_quality_inputs_from_live_events(self):
        """event_stats and feature_dicts give quality.py what it checks."""
        records = self.raw(
            [
                event("symptom_report", "2026-11-10T02:05:00Z",
                      event_id='["symptom_report","a"]', age=30, available_beds=50),
                # Same event resent: counted once, as in the features.
                event("symptom_report", "2026-11-10T02:05:00Z",
                      event_id='["symptom_report","a"]', age=30, available_beds=50),
                # A bed-reporting event without beds, and an impossible age.
                event("clinic_visit", "2026-11-10T02:10:00Z",
                      event_id='["clinic_visit","b"]', age=150),
                event("vaccination", "2026-11-10T03:10:00Z",
                      event_id='["vaccination","c"]', age=40),
            ]
        )
        live = features.prepare_events(records, "live")
        stats = {(s["region"], s["hour"]): s for s in features.event_stats(live)}
        self.assertEqual(
            stats[("Boston", "2026-11-10T02:00:00Z")],
            {"region": "Boston", "hour": "2026-11-10T02:00:00Z", "events": 2,
             "missing_beds": 1, "bad_age": 1},
        )
        self.assertEqual(stats[("Boston", "2026-11-10T03:00:00Z")]["events"], 1)

        rows = features.feature_dicts(
            features.compute_features(
                live, "live", datetime(2026, 11, 10, 2), datetime(2026, 11, 10, 2)
            )
        )
        boston = [row for row in rows if row["region"] == "Boston"][0]
        self.assertEqual(boston["hour"], "2026-11-10T02:00:00Z")
        verdict = quality.evaluate([boston], list(stats.values()))[0]
        self.assertFalse(verdict["passed"])
        self.assertIn("1 bed-reporting events have no available_beds", verdict["reasons"])
        self.assertIn("1 events have an age missing or outside 0 to 120", verdict["reasons"])
        live.unpersist()

    def test_status_log_is_append_only_and_duplicate_safe(self):
        log_sql = features.status_log_sql()
        self.assertIn("INSERT INTO outbreak_status_log", log_sql)
        self.assertIn(
            "ON CONFLICT (region, hour, released_at, status) DO NOTHING",
            log_sql,
        )
        self.assertIn("source", log_sql)

    def test_training_reads_trusted_status_view(self):
        feature_rows = Mock()
        quality_rows = Mock()
        trusted_statuses = Mock()
        spark = Mock()
        spark.read.jdbc.side_effect = [feature_rows, quality_rows, trusted_statuses]
        failed = quality_rows.filter.return_value.select.return_value
        checked_rows = Mock()
        feature_rows.join.return_value = checked_rows
        labeled = Mock()
        checked_rows.join.return_value = labeled
        settings = {
            "host": "postgres",
            "port": 5432,
            "dbname": "engine",
            "user": "test",
            "password": "test",
        }

        result = train.load_training_rows(spark, settings)

        self.assertEqual(result, (labeled, checked_rows))
        tables = [call.args[1] for call in spark.read.jdbc.call_args_list]
        self.assertEqual(tables, ["features_hourly", "data_quality", "trusted_status"])
        # Region-hours that failed data quality are left out.
        feature_rows.join.assert_called_once_with(failed, ["region", "hour"], "left_anti")

    def test_merge_sql_guards_latest_status_and_keeps_features_merge(self):
        feature_sql = features.merge_sql(
            "features_hourly",
            ("region", "hour", "source", "transported"),
            ("source", "transported"),
            ("hour",),
            True,
        )
        self.assertIn("hour::timestamptz", feature_sql)
        self.assertIn("computed_at", feature_sql)
        self.assertIn("ON CONFLICT (region, hour) DO UPDATE", feature_sql)
        self.assertNotIn("released_at <=", feature_sql)

        status_sql = features.merge_sql(
            "outbreak_status",
            ("region", "hour", "status", "released_at", "source"),
            ("status", "released_at", "source"),
            ("hour", "released_at"),
            False,
        )
        self.assertIn("released_at::timestamptz", status_sql)
        self.assertNotIn("computed_at", status_sql)
        self.assertIn("source = EXCLUDED.source", status_sql)
        self.assertIn(
            "WHERE outbreak_status.released_at IS NULL"
            " OR outbreak_status.released_at <= EXCLUDED.released_at",
            status_sql,
        )

    def test_statuses_parse_real_kafka_frames_with_metadata_columns(self):
        """Real Kafka input also has timestamp, partition and offset columns."""
        def record(status_value, released_at, offset, source):
            body = dict(region="Boston", hour="2026-12-03T20:00:00Z",
                        status=status_value, released_at=released_at, source=source)
            return (json.dumps(body).encode(), 0, offset,
                    datetime(2026, 12, 4, 0, offset, tzinfo=timezone.utc))
        kafka = self.spark.createDataFrame(
            [record("LOW", "2026-12-03T21:05:00Z", 1, "ai"),
             record("ALERT", "2026-12-04T03:00:00Z", 2, "staff")],
            T.StructType([
                T.StructField("value", T.BinaryType(), False),
                T.StructField("partition", T.IntegerType(), False),
                T.StructField("offset", T.LongType(), False),
                T.StructField("timestamp", T.TimestampType(), False),
            ]),
        )
        statuses = features.prepare_statuses(kafka)
        self.assertEqual(statuses.count(), 2)
        latest = features.latest_statuses(statuses).collect()
        self.assertEqual([(r["status"], r["source"]) for r in latest], [("ALERT", "staff")])

    def test_holdout_uses_three_most_recent_days_with_labels(self):
        labeled = self.spark.createDataFrame(
            [
                (datetime(2026, 10, 26, 2),),
                (datetime(2026, 10, 28, 1),),
                (datetime(2026, 10, 30, 0),),
                (datetime(2026, 10, 30, 12),),
                (datetime(2026, 10, 31, 0),),
            ],
            ["hour"],
        )
        self.assertEqual(
            train.holdout_start_for(labeled),
            datetime(2026, 10, 28, tzinfo=timezone.utc),
        )

    def test_training_uses_fixed_class_order_and_emits_numeric_model(self):
        rows = []
        for class_index, label in enumerate(train.CLASSES):
            for sample in range(6):
                row = {
                    "region": features.REGIONS[sample % len(features.REGIONS)],
                    "hour": datetime(2026, 10, 26, sample),
                    "status": label,
                }
                for feature_index, name in enumerate(train.FEATURE_NAMES):
                    row[name] = (
                        float(class_index * 3 + sample)
                        if feature_index == 0
                        else float((sample + feature_index) % 4)
                    )
                rows.append(row)
        frame = self.spark.createDataFrame(rows)
        indexer, assembler, scaler, model = train._fit_model(frame)
        self.assertEqual(tuple(indexer.labels), train.CLASSES)
        numbers = train.extract_model_numbers(scaler, model)
        _, _, second_scaler, second_model = train._fit_model(frame)
        self.assertEqual(
            numbers,
            train.extract_model_numbers(second_scaler, second_model),
        )
        self.assertEqual(len(numbers["coefficients"]), 3)
        self.assertTrue(
            all(
                len(values) == len(train.FEATURE_NAMES)
                for values in numbers["coefficients"]
            )
        )
        self.assertEqual(len(numbers["intercepts"]), 3)
        self.assertEqual(len(numbers["scaler_mean"]), len(train.FEATURE_NAMES))


if __name__ == "__main__":
    unittest.main()
