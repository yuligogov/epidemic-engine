"""Unit tests for app/monitor.py. Run: python -B -m unittest discover -s tests -v"""

import io
import os
import sys
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import monitor  # noqa: E402

GOOD = [("LOW", "LOW")] * 100 + [("WATCH", "WATCH")] * 12 + [("WATCH", "LOW")] * 2
BROKEN = [("ALERT", "LOW")] * 100 + [("ALERT", "WATCH")] * 12


class WindowMetricsTest(unittest.TestCase):
    def test_good_window(self):
        m = monitor.window_metrics(GOOD)
        self.assertEqual(m["labeled"], 114)
        self.assertEqual(m["correct"], 112)
        self.assertEqual(m["classes_in_macro_f1"], ["LOW", "WATCH"])
        self.assertGreater(m["macro_f1"], 0.9)
        self.assertIsNone(m["alert_recall"])
        self.assertIsNone(monitor.breach(m))

    def test_broken_version_fails_macro_f1(self):
        m = monitor.window_metrics(BROKEN)
        self.assertEqual(m["macro_f1"], 0.0)
        self.assertEqual(monitor.breach(m), ("macro_f1", 0.0, monitor.MACRO_F1_THRESHOLD))

    def test_rare_class_left_out_of_macro_f1(self):
        # One WATCH label, missed: without the guard macro F1 would halve.
        pairs = [("LOW", "LOW")] * 60 + [("LOW", "WATCH")]
        m = monitor.window_metrics(pairs)
        self.assertEqual(m["classes_in_macro_f1"], ["LOW"])
        self.assertIsNone(monitor.breach(m))

    def test_alert_recall_needs_enough_alert_labels(self):
        two = [("LOW", "LOW")] * 60 + [("LOW", "ALERT")] * 2
        self.assertIsNone(monitor.window_metrics(two)["alert_recall"])
        three = [("LOW", "LOW")] * 60 + [("LOW", "ALERT")] * 3
        m = monitor.window_metrics(three)
        self.assertEqual(m["alert_recall"], 0.0)
        self.assertEqual(monitor.breach(m)[0], "alert_recall")

    def test_alert_recall_checked_before_macro_f1(self):
        pairs = ([("ALERT", "LOW")] * 60 + [("LOW", "ALERT")] * 5)
        self.assertEqual(monitor.breach(monitor.window_metrics(pairs))[0], "alert_recall")


class FakeCursor:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class FakeConn:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return FakeCursor()


def rows_for(pairs):
    start = datetime(2026, 12, 11, tzinfo=timezone.utc)
    return [{"region": f"r{i % 5}", "hour": start + timedelta(hours=i // 5),
             "decision": d, "status": s} for i, (d, s) in enumerate(pairs)]


class RunTest(unittest.TestCase):
    def run_with(self, pairs, earlier=None, rolled_to="lr-old"):
        patches = {
            "active": mock.patch.object(monitor.db, "active_model_row",
                                        return_value={"version_id": "lr-bad"}),
            "earlier": mock.patch.object(monitor, "earlier_alert", return_value=earlier),
            "pairs": mock.patch.object(monitor, "window_pairs",
                                       return_value=rows_for(pairs)),
            "raise": mock.patch.object(monitor.alerts, "raise_alert",
                                       return_value={"alert_id": 41}),
            "roll": mock.patch.object(monitor, "roll_back", return_value=rolled_to),
        }
        mocks = {name: p.start() for name, p in patches.items()}
        for p in patches.values():
            self.addCleanup(p.stop)
        with redirect_stdout(io.StringIO()):
            outcome = monitor.run(FakeConn(), object())
        return outcome, mocks

    def test_too_few_statuses_is_skipped(self):
        outcome, m = self.run_with(BROKEN[:monitor.MIN_LABELED - 1])
        self.assertEqual(outcome, "skipped")
        m["raise"].assert_not_called()
        m["roll"].assert_not_called()

    def test_good_version_is_left_alone(self):
        outcome, m = self.run_with(GOOD)
        self.assertEqual(outcome, "ok")
        m["raise"].assert_not_called()

    def test_broken_version_alerts_then_rolls_back(self):
        outcome, m = self.run_with(BROKEN)
        self.assertEqual(outcome, "rolled_back")
        args = m["raise"].call_args
        self.assertEqual(args.args[2:4], ("model_accuracy", "lr-bad"))
        self.assertEqual(args.kwargs["value"], 0.0)
        m["roll"].assert_called_once()
        self.assertEqual(m["roll"].call_args.args[2:], ("lr-bad", 41))

    def test_no_previous_version_leaves_the_alert(self):
        outcome, _ = self.run_with(BROKEN, rolled_to=None)
        self.assertEqual(outcome, "alerted")

    def test_earlier_alert_finishes_rollback_without_a_second_alert(self):
        outcome, m = self.run_with(BROKEN, earlier=17)
        self.assertEqual(outcome, "rolled_back")
        m["raise"].assert_not_called()
        m["pairs"].assert_not_called()
        self.assertEqual(m["roll"].call_args.args[2:], ("lr-bad", 17))


if __name__ == "__main__":
    unittest.main()
