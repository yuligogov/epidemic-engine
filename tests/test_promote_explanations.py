"""The parity check covers top features.

Run: python -B -m unittest discover -s tests -v
"""

import os
import sys
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import promote  # noqa: E402
import scoring  # noqa: E402

MODEL = scoring.model_from_row({
    "version_id": "v-test",
    "classes": '["LOW", "WATCH", "ALERT"]',
    "feature_names": '["a", "b", "c"]',
    "coefficients": "[[1.0, -2.0, 0.5], [0, 0, 0], [-1.0, 2.0, -0.5]]",
    "intercepts": "[1.0, 0.0, -1.0]",
    "scaler_mean": "[0, 0, 0]",
    "scaler_std": "[1, 1, 1]",
    "fill_values": "[0, 0, 0]",
})
FEATURES = {"a": 1.0, "b": 0.5, "c": 4.0}
HOUR = datetime(2026, 12, 1, tzinfo=timezone.utc)


class FakeCursor:
    def __init__(self, samples):
        self.samples = samples

    def execute(self, sql, params):
        pass

    def fetchall(self):
        return self.samples


def sample():
    """A parity sample where Spark agrees with Python."""
    decision, probs = scoring.score(MODEL, FEATURES)
    return {"region": "Boston", "hour": HOUR, "computed_at": HOUR,
            "p_low": probs["LOW"], "p_watch": probs["WATCH"], "p_alert": probs["ALERT"],
            "decision": decision,
            "spark_top_features": scoring.explain(MODEL, FEATURES, decision),
            **FEATURES}


def check(s):
    return promote.parity_check(FakeCursor([s]), MODEL)


class ExplanationParityTest(unittest.TestCase):
    def test_matching_top_features_pass(self):
        passed, report = check(sample())
        self.assertTrue(passed, report)

    def test_different_order_fails(self):
        s = sample()
        s["spark_top_features"].reverse()
        passed, report = check(s)
        self.assertFalse(passed)
        self.assertEqual(report["explanation_mismatches"], 1)

    def test_contribution_outside_tolerance_fails(self):
        s = sample()
        s["spark_top_features"][2]["contribution"] += 1e-4
        passed, _ = check(s)
        self.assertFalse(passed)

    def test_break_explanation_fails_only_the_explanation(self):
        s = sample()  # built before the fault, like Spark's stored copy
        with mock.patch.dict(os.environ, {"BREAK_EXPLANATION": "1"}):
            passed, report = check(s)
        self.assertFalse(passed)
        self.assertEqual(report["explanation_mismatches"], 1)
        self.assertLess(report["max_difference"], promote.PARITY_TOLERANCE)

    def test_older_versions_without_top_features_still_pass(self):
        s = sample()
        s["spark_top_features"] = None
        passed, _ = check(s)
        self.assertTrue(passed)


if __name__ == "__main__":
    unittest.main()
