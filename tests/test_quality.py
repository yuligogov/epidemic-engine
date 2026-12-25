"""Unit tests for spark/app/quality.py, the data-quality rules.

quality.py has no Spark import, so these run with plain Python:
    python -B -m unittest discover -s tests -v
"""

import io
import json
import os
import sys
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark", "app"))

import quality  # noqa: E402

HOUR = "2026-12-10T13:00:00Z"


def good_row(**changes):
    row = {
        "region": "Boston",
        "hour": HOUR,
        "general_health_report": 20,
        "clinic_visit": 30,
        "emergency_incident": 60,
        "vaccination": 15,
        "symptom_report": 40,
        "hospital_admission": 35,
        "transported": 25,
        "admissions_per_report": 0.875,
        "min_beds": 120.0,
        "avg_beds": 300.5,
        "severe_share": 0.2,
        "sniffles_share": 0.6,
    }
    row.update(changes)
    return row


def stats(hour, events, region="Boston", missing_beds=0, bad_age=0):
    return {"region": region, "hour": hour, "events": events,
            "missing_beds": missing_beds, "bad_age": bad_age}


class FeatureRangeTest(unittest.TestCase):
    def test_good_row_has_no_reasons(self):
        self.assertEqual(quality.feature_reasons(good_row()), [])

    def test_empty_hour_with_no_ratios_is_fine(self):
        row = good_row(clinic_visit=0, symptom_report=0, hospital_admission=0,
                       admissions_per_report=None, min_beds=None, avg_beds=None,
                       severe_share=None, sniffles_share=None)
        self.assertEqual(quality.feature_reasons(row), [])

    def test_negative_beds(self):
        reasons = quality.feature_reasons(good_row(min_beds=-5.0))
        self.assertIn("min_beds -5.0 is negative", reasons)

    def test_share_outside_zero_to_one(self):
        reasons = quality.feature_reasons(good_row(severe_share=1.5))
        self.assertEqual(reasons, ["severe_share 1.5 is outside 0 to 1"])

    def test_min_above_average(self):
        reasons = quality.feature_reasons(good_row(min_beds=400.0, avg_beds=300.0))
        self.assertEqual(reasons, ["min_beds 400.0 is above avg_beds 300.0"])

    def test_missing_and_negative_counts(self):
        reasons = quality.feature_reasons(good_row(vaccination=None, clinic_visit=-1))
        self.assertIn("vaccination count is missing", reasons)
        self.assertIn("clinic_visit count is negative (-1)", reasons)

    def test_nan_is_rejected(self):
        reasons = quality.feature_reasons(good_row(avg_beds=float("nan")))
        self.assertEqual(reasons, ["avg_beds is not a finite number"])

    def test_bed_reports_without_bed_numbers(self):
        reasons = quality.feature_reasons(good_row(min_beds=None, avg_beds=None))
        self.assertEqual(reasons, ["105 bed reports but no bed numbers"])

    def test_more_transported_than_incidents(self):
        reasons = quality.feature_reasons(good_row(transported=61))
        self.assertEqual(reasons, ["transported 61 is above emergency incidents 60"])


class EventFieldTest(unittest.TestCase):
    def test_clean_events(self):
        self.assertEqual(quality.event_reasons(stats(HOUR, 200)), [])
        self.assertEqual(quality.event_reasons(None), [])

    def test_missing_beds_and_bad_age(self):
        reasons = quality.event_reasons(stats(HOUR, 200, missing_beds=2, bad_age=1))
        self.assertEqual(reasons, [
            "2 bed-reporting events have no available_beds",
            "1 events have an age missing or outside 0 to 120",
        ])


class VolumeTest(unittest.TestCase):
    def test_normal_hour_passes(self):
        reason, measures = quality.volume_check(180, [200] * 24)
        self.assertIsNone(reason)
        self.assertEqual(measures["baseline_median"], 200)
        self.assertEqual(measures["minimum_events"], 50)

    def test_empty_hour_fails(self):
        reason, _ = quality.volume_check(0, [200] * 24)
        self.assertIn("0 events is below 25% of the median 200", reason)

    def test_surge_passes(self):
        # An outbreak raises volume; only the low side is checked.
        reason, _ = quality.volume_check(5000, [200] * 24)
        self.assertIsNone(reason)

    def test_too_little_history_is_skipped(self):
        reason, measures = quality.volume_check(0, [200] * 5)
        self.assertIsNone(reason)
        self.assertEqual(measures["volume_check"], "skipped: not enough earlier hours")

    def test_tiny_baseline_is_skipped(self):
        reason, measures = quality.volume_check(0, [10] * 24)
        self.assertIsNone(reason)
        self.assertEqual(measures["volume_check"], "skipped: baseline too small")

    def test_median_ignores_one_outage_hour(self):
        reason, measures = quality.volume_check(150, [200] * 23 + [0])
        self.assertIsNone(reason)
        self.assertEqual(measures["baseline_median"], 200)


def earlier_hours(count, events, region="Boston"):
    """Stats for the ``count`` hours just before HOUR."""
    start = quality.parse_hour(HOUR)
    return [stats(quality.hour_text(start - timedelta(hours=back)), events, region)
            for back in range(count, 0, -1)]


class EvaluateTest(unittest.TestCase):
    def test_good_hour_passes(self):
        verdicts = quality.evaluate([good_row()],
                                    earlier_hours(24, 200) + [stats(HOUR, 200)])
        self.assertEqual(len(verdicts), 1)
        self.assertTrue(verdicts[0]["passed"])
        self.assertEqual(verdicts[0]["reasons"], [])
        self.assertEqual(verdicts[0]["hour"], HOUR)
        self.assertEqual(verdicts[0]["measures"]["events"], 200)

    def test_unrouted_hour_fails(self):
        # The pipeline did not run: the hour has no events at all, so the
        # feature row is all zeros. It must not be decided.
        empty = good_row(general_health_report=0, clinic_visit=0,
                         emergency_incident=0, vaccination=0, symptom_report=0,
                         hospital_admission=0, transported=0,
                         admissions_per_report=None, min_beds=None,
                         avg_beds=None, severe_share=None, sniffles_share=None)
        verdict = quality.evaluate([empty], earlier_hours(24, 200))[0]
        self.assertFalse(verdict["passed"])
        self.assertEqual(len(verdict["reasons"]), 1)
        self.assertIn("0 events is below", verdict["reasons"][0])

    def test_regions_use_their_own_baseline(self):
        # NYC is quieter than Boston; 40 events is normal for NYC.
        rows = [good_row(), good_row(region="NYC")]
        event_stats = (earlier_hours(24, 200) + earlier_hours(24, 40, "NYC")
                       + [stats(HOUR, 200), stats(HOUR, 40, "NYC")])
        verdicts = quality.evaluate(rows, event_stats)
        self.assertEqual([v["passed"] for v in verdicts], [True, True])

    def test_hours_before_any_data_are_not_counted_as_quiet(self):
        # Only 3 hours of data exist before this one: the volume check is
        # skipped rather than comparing with 21 made-up empty hours.
        verdict = quality.evaluate([good_row()],
                                   earlier_hours(3, 200) + [stats(HOUR, 1)])[0]
        self.assertTrue(verdict["passed"])
        self.assertEqual(verdict["measures"]["baseline_hours"], 3)

    def test_bad_value_and_low_volume_both_reported(self):
        verdict = quality.evaluate([good_row(min_beds=-1.0)],
                                   earlier_hours(24, 200) + [stats(HOUR, 10)])[0]
        self.assertFalse(verdict["passed"])
        self.assertEqual(len(verdict["reasons"]), 2)

    def test_upsert_values_are_json(self):
        verdict = quality.evaluate([good_row(min_beds=-1.0)],
                                   earlier_hours(24, 200) + [stats(HOUR, 200)])[0]
        region, hour, passed, reasons, measures = quality.upsert_values([verdict])[0]
        self.assertEqual((region, hour, passed), ("Boston", HOUR, False))
        self.assertEqual(json.loads(reasons), ["min_beds -1.0 is negative"])
        self.assertEqual(json.loads(measures)["events"], 200)


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        self.log.append(("insert", params))

    def fetchone(self):
        return (len(self.log), datetime(2026, 12, 10, 14, 16, tzinfo=timezone.utc))


class FakeConn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return FakeCursor(self.log)

    def commit(self):
        self.log.append(("commit",))


class AlertTest(unittest.TestCase):
    def verdicts(self):
        good = {"region": "Boston", "hour": HOUR, "passed": True, "reasons": [],
                "measures": {"events": 200}}
        bad = {"region": "Austin", "hour": HOUR, "passed": False,
               "reasons": ["0 events is below 25% of the median 180"],
               "measures": {"events": 0, "minimum_events": 45.0}}
        return [good, bad]

    def test_one_alert_per_failed_batch_row_then_topic_then_log(self):
        conn, sent = FakeConn(), []
        out = io.StringIO()
        with redirect_stdout(out):
            raised = quality.raise_alerts(conn, sent.extend, self.verdicts())

        self.assertEqual(len(raised), 1)
        # The row is stored and committed before anything is published.
        self.assertEqual([entry[0] for entry in conn.log], ["insert", "commit"])
        kind, subject, value, threshold, message, details = conn.log[0][1]
        self.assertEqual(kind, "data_quality")
        self.assertEqual(subject, f"features Austin {HOUR}")
        self.assertEqual((value, threshold), (0, 45.0))
        self.assertIn("kept out of decisions and training", message)
        self.assertEqual(json.loads(details)["region"], "Austin")
        # Published to the topic keyed by kind, and logged.
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0][0], "data_quality")
        self.assertEqual(json.loads(sent[0][1])["subject"], f"features Austin {HOUR}")
        logged = [json.loads(line) for line in out.getvalue().splitlines()]
        self.assertEqual(logged[-1]["msg"], "ALERT")
        self.assertEqual(logged[-1]["kind"], "data_quality")

    def test_publish_failure_keeps_the_stored_alert(self):
        def broken_publish(messages):
            raise RuntimeError("kafka down")

        conn = FakeConn()
        out = io.StringIO()
        with redirect_stdout(out):
            raised = quality.raise_alerts(conn, broken_publish, self.verdicts())
        self.assertEqual(len(raised), 1)
        self.assertIn(("commit",), conn.log)
        self.assertIn("could not publish", out.getvalue())

    def test_no_failures_no_alerts(self):
        conn, sent = FakeConn(), []
        raised = quality.raise_alerts(conn, sent.extend, self.verdicts()[:1])
        self.assertEqual((raised, sent, conn.log), ([], [], []))


if __name__ == "__main__":
    unittest.main()
