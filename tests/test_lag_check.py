"""Unit tests for app/lag_check.py. Run: python -B -m unittest discover -s tests -v"""

import io
import os
import sys
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import lag_check  # noqa: E402

NOW = datetime(2026, 12, 12, 19, 30, tzinfo=timezone.utc)


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.result = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        if "FROM alerts" in sql:
            state = self.conn.states.get(params)
            self.result = {"state": state} if state else None
        else:
            table = next(t for t, q in lag_check.FRESHNESS_TABLES.items() if q == sql)
            self.result = {"max": self.conn.newest.get(table)}

    def fetchone(self):
        return self.result


class FakeConn:
    def __init__(self, states=None, newest=None):
        self.states = states or {}  # (kind, subject) -> state of its last alert
        self.newest = newest or {}  # table -> newest hour

    def cursor(self):
        return FakeCursor(self)

    def rollback(self):
        pass


def all_tables(hours_old):
    return {t: NOW - timedelta(hours=hours_old) for t in lag_check.FRESHNESS_TABLES}


def run_freshness(conn):
    with mock.patch.object(lag_check.alerts, "raise_alert") as raised, \
            redirect_stdout(io.StringIO()):
        lag_check.check_freshness(conn, producer=None, now=NOW)
    return raised


class PartitionLagTest(unittest.TestCase):
    def test_lag(self):
        self.assertEqual(lag_check.partition_lag(900, low=0, high=1000), 100)
        self.assertEqual(lag_check.partition_lag(1000, low=0, high=1000), 0)

    def test_no_committed_offset(self):
        self.assertEqual(lag_check.partition_lag(-1001, low=50, high=1000), 950)


class NextActionTest(unittest.TestCase):
    def test_fires_once_then_resolves(self):
        self.assertEqual(lag_check.next_action(True, None), "fire")
        self.assertIsNone(lag_check.next_action(True, "firing"))
        self.assertEqual(lag_check.next_action(False, "firing"), "resolve")
        self.assertIsNone(lag_check.next_action(False, "resolved"))
        self.assertEqual(lag_check.next_action(True, "resolved"), "fire")


class FreshnessTest(unittest.TestCase):
    def test_normal_hour(self):
        run_freshness(FakeConn(newest=all_tables(1.5))).assert_not_called()

    def test_stale_tables_fire(self):
        raised = run_freshness(FakeConn(newest=all_tables(4)))
        self.assertEqual(raised.call_count, len(lag_check.FRESHNESS_TABLES))
        _, _, kind, subject, message = raised.call_args_list[0].args
        self.assertEqual((kind, subject), ("freshness", "features_hourly"))
        self.assertIn("4.0 hours old", message)

    def test_still_stale_does_not_repeat(self):
        states = {("freshness", t): "firing" for t in lag_check.FRESHNESS_TABLES}
        run_freshness(FakeConn(states, all_tables(6))).assert_not_called()

    def test_fresh_again_resolves(self):
        raised = run_freshness(FakeConn({("freshness", "decisions"): "firing"},
                                        all_tables(1.5)))
        raised.assert_called_once()
        self.assertEqual(raised.call_args.kwargs["details"]["state"], "resolved")

    def test_empty_table_is_stale(self):
        newest = all_tables(1.5)
        newest["decisions"] = None
        raised = run_freshness(FakeConn(newest=newest))
        self.assertIn("no rows", raised.call_args.args[4])


class LagTest(unittest.TestCase):
    def test_only_the_group_over_its_limit_fires(self):
        lags = {"team02-validate": (6500, {0: 6500}),
                "team02-route-enrich": (0, {0: 0, 1: 0, 2: 0})}
        with mock.patch.object(lag_check, "consumer_lag", side_effect=lambda g, t: lags[g]), \
                mock.patch.object(lag_check.alerts, "raise_alert") as raised, \
                redirect_stdout(io.StringIO()):
            lag_check.check_lag(FakeConn(), producer=None)
        raised.assert_called_once()
        self.assertEqual(raised.call_args.args[3], "team02-validate")
        self.assertIn("6500 events behind", raised.call_args.args[4])


if __name__ == "__main__":
    unittest.main()
