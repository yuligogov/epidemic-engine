"""Unit tests for app/scoring.py. Run: python -B -m unittest discover -s tests -v"""

import math
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import scoring  # noqa: E402

ROW = {
    "version_id": "v-test",
    "classes": '["LOW", "WATCH", "ALERT"]',
    "feature_names": '["a", "b"]',
    "coefficients": "[[1.0, 0.0], [0.0, 1.0], [-1.0, -1.0]]",
    "intercepts": "[0.0, 0.5, -0.5]",
    "scaler_mean": "[10.0, 2.0]",
    "scaler_std": "[2.0, 0.0]",
    "fill_values": "[10.0, 2.0]",
}


def softmax(margins):
    exps = [math.exp(m) for m in margins]
    return [e / sum(exps) for e in exps]


class ScoringTest(unittest.TestCase):
    def setUp(self):
        self.model = scoring.model_from_row(ROW)

    def test_scaling_and_zero_std(self):
        # a: (14 - 10) / 2 = 2.0; b has std 0, so it scales to 0.0
        self.assertEqual(scoring.feature_vector(self.model, {"a": 14, "b": 99}), [2.0, 0.0])

    def test_missing_values_use_fill_values(self):
        self.assertEqual(scoring.feature_vector(self.model, {"a": None}), [0.0, 0.0])
        self.assertEqual(scoring.feature_vector(self.model, {"a": float("nan")}), [0.0, 0.0])

    def test_probabilities_match_softmax_by_hand(self):
        probs = scoring.probabilities(self.model, {"a": 14, "b": 3})
        # x = [2, 0]; margins: LOW 2.0, WATCH 0.5, ALERT -2.5
        expected = softmax([2.0, 0.5, -2.5])
        for cls, p in zip(("LOW", "WATCH", "ALERT"), expected):
            self.assertAlmostEqual(probs[cls], p, places=12)
        self.assertAlmostEqual(sum(probs.values()), 1.0, places=12)

    def test_decision_is_most_likely_class(self):
        decision, _ = scoring.score(self.model, {"a": 14, "b": 3})
        self.assertEqual(decision, "LOW")
        decision, _ = scoring.score(self.model, {"a": 4, "b": 3})  # x = [-3, 0]
        self.assertEqual(decision, "ALERT")

    def test_tie_goes_to_first_class(self):
        tie = dict(ROW, intercepts="[0.0, 0.0, 0.0]", coefficients="[[0,0],[0,0],[0,0]]")
        decision, _ = scoring.score(scoring.model_from_row(tie), {"a": 1, "b": 1})
        self.assertEqual(decision, "LOW")

    def test_large_margins_do_not_overflow(self):
        big = dict(ROW, intercepts="[1000.0, 0.0, -1000.0]")
        probs = scoring.probabilities(scoring.model_from_row(big), {"a": 10, "b": 2})
        self.assertAlmostEqual(probs["LOW"], 1.0)

    def test_break_feature_order_changes_the_result(self):
        model = scoring.model_from_row(dict(ROW, scaler_std="[2.0, 1.0]"))
        row = {"a": 14, "b": 3}
        normal = scoring.probabilities(model, row)
        with mock.patch.dict(os.environ, {"BREAK_FEATURE_ORDER": "1"}):
            broken = scoring.probabilities(model, row)
        self.assertNotAlmostEqual(normal["LOW"], broken["LOW"], places=6)

    def test_explain_ranks_contributions_for_the_decided_class(self):
        model = scoring.model_from_row(dict(
            ROW, feature_names='["a", "b", "c", "d"]',
            coefficients="[[1.0, -3.0, 0.5, 2.0], [0, 0, 0, 0], [0, 0, 0, 0]]",
            scaler_mean="[0, 0, 0, 0]", scaler_std="[1, 1, 1, 1]",
            fill_values="[0, 0, 0, 0]"))
        # contributions for LOW: a 1*2=2, b -3*1=-3, c 0.5*2=1, d 2*-1=-2
        top = scoring.explain(model, {"a": 2, "b": 1, "c": 2, "d": -1}, "LOW")
        self.assertEqual([f["feature"] for f in top], ["b", "a", "d"])  # tie a/d: feature order
        self.assertEqual([f["contribution"] for f in top], [-3.0, 2.0, -2.0])

    def test_explain_uses_scaled_and_filled_values(self):
        # a: (14 - 10) / 2 = 2.0 times WATCH's 0.0; b has std 0, so 0.0
        top = scoring.explain(self.model, {"a": 14, "b": None}, "WATCH", top=2)
        self.assertEqual(top, [{"feature": "a", "contribution": 0.0},
                               {"feature": "b", "contribution": 0.0}])
        top = scoring.explain(self.model, {"a": 14, "b": 3}, "ALERT", top=1)
        self.assertEqual(top, [{"feature": "a", "contribution": -2.0}])

    def test_rejects_misshaped_model(self):
        with self.assertRaises(ValueError):
            scoring.model_from_row(dict(ROW, intercepts="[0.0, 0.5]"))
        with self.assertRaises(ValueError):
            scoring.model_from_row(dict(ROW, fill_values="[1.0]"))


if __name__ == "__main__":
    unittest.main()
