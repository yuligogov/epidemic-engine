import json
import sys
import unittest
from pathlib import Path

from pyspark.sql import SparkSession, types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
from analytics import compute_analytics, prepare_events, routed_topics


def event(event_id, event_type, timestamp, available_beds=None):
    value = {
        "event_id": event_id,
        "event_type": event_type,
        "region": "Boston",
        "timestamp": timestamp,
    }
    if available_beds is not None:
        value["available_beds"] = available_beds
    return json.dumps(value).encode("utf-8")


class AnalyticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("phase2-analytics-tests")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.conf.set("spark.sql.session.timeZone", "UTC")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_topic_names_cover_all_six_types(self):
        self.assertEqual(
            routed_topics("team99"),
            [
                f"events.team99.{event_type}"
                for event_type in (
                    "general_health_report",
                    "clinic_visit",
                    "emergency_incident",
                    "vaccination",
                    "symptom_report",
                    "hospital_admission",
                )
            ],
        )

    def test_cutoff_deduplication_and_hourly_analytics(self):
        records = [
            event("admit-1", "hospital_admission", "2026-11-10T00:40:00Z", 5),
            event("admit-1", "hospital_admission", "2026-11-10T00:40:00Z", 5),
            event("symptom-1", "symptom_report", "2026-11-10T00:50:00Z", 7),
            event("visit-1", "clinic_visit", "2026-11-10T00:45:00Z", 9),
            event("health-1", "general_health_report", "2026-11-10T00:30:00Z"),
            event("incident-1", "emergency_incident", "2026-11-10T00:35:00Z"),
            event("vax-1", "vaccination", "2026-11-10T00:36:00Z"),
            event("admit-2", "hospital_admission", "2026-11-10T01:10:00Z", 3),
            event("old-1", "vaccination", "2026-11-10T00:29:59Z"),
        ]
        raw = self.spark.createDataFrame(
            [(record,) for record in records],
            T.StructType([T.StructField("value", T.BinaryType(), False)]),
        )

        prepared = prepare_events(raw)
        outputs = compute_analytics(prepared)

        self.assertEqual(prepared.count(), 7)
        self.assertEqual(
            outputs["event_counts_hourly"]
            .filter("hour = TIMESTAMP '2026-11-10 00:00:00'")
            .agg({"events": "sum"})
            .first()[0],
            6,
        )

        severity = {
            row.hour.strftime("%H"): row
            for row in outputs["region_severity_hourly"].collect()
        }
        self.assertEqual(severity["00"].admissions, 1)
        self.assertEqual(severity["00"].symptom_reports, 1)
        self.assertEqual(severity["00"].admissions_per_report, 1.0)
        self.assertEqual(severity["01"].admissions, 1)
        self.assertEqual(severity["01"].symptom_reports, 0)
        self.assertIsNone(severity["01"].admissions_per_report)

        beds = {
            row.hour.strftime("%H"): row
            for row in outputs["bed_pressure_hourly"].collect()
        }
        self.assertEqual(beds["00"].min_beds, 5)
        self.assertEqual(beds["00"].avg_beds, 7.0)
        self.assertEqual(beds["00"].reports, 3)
        self.assertEqual(beds["01"].min_beds, 3)
        self.assertEqual(beds["01"].reports, 1)

    def test_rejects_missing_analytics_identity(self):
        raw = self.spark.createDataFrame(
            [(json.dumps({"event_type": "vaccination"}).encode("utf-8"),)],
            T.StructType([T.StructField("value", T.BinaryType(), False)]),
        )
        with self.assertRaisesRegex(ValueError, "analytics fields"):
            prepare_events(raw)


if __name__ == "__main__":
    unittest.main()
