"""Unit tests for app/alerts.py. Run: python -B -m unittest discover -s tests -v"""

import io
import json
import os
import sys
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import alerts  # noqa: E402
import topics  # noqa: E402

RAISED_AT = datetime(2026, 12, 10, 14, 0, tzinfo=timezone.utc)


class FakeCursor:
    def __init__(self, calls):
        self.calls = calls

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params):
        self.calls.append(("execute", sql, params))

    def fetchone(self):
        return {"alert_id": 7, "raised_at": RAISED_AT}


class FakeConn:
    def __init__(self):
        self.calls = []

    def cursor(self):
        return FakeCursor(self.calls)

    def commit(self):
        self.calls.append(("commit",))


class FakeProducer:
    def __init__(self, unconfirmed=0):
        self.messages = []
        self.unconfirmed = unconfirmed

    def produce(self, topic, key, value):
        self.messages.append((topic, key, value))

    def flush(self, timeout):
        return self.unconfirmed


def raise_one(conn, producer, **overrides):
    args = dict(kind="consumer_lag", subject="team02-validate",
                message="validate is behind", value=12000.0, threshold=5000.0,
                details={"partition_lag": [12000, 0, 0]})
    args.update(overrides)
    out = io.StringIO()
    with redirect_stdout(out):
        alert = alerts.raise_alert(conn, producer, **args)
    return alert, out.getvalue().splitlines()


class AlertsTest(unittest.TestCase):
    def test_writes_row_then_commits(self):
        conn, producer = FakeConn(), FakeProducer()
        raise_one(conn, producer)
        self.assertEqual(conn.calls[0][0], "execute")
        self.assertIn("INSERT INTO alerts", conn.calls[0][1])
        self.assertEqual(conn.calls[0][2][:5],
                         ("consumer_lag", "team02-validate", 12000.0, 5000.0,
                          "validate is behind"))
        self.assertEqual(json.loads(conn.calls[0][2][5]), {"partition_lag": [12000, 0, 0]})
        self.assertEqual(conn.calls[1], ("commit",))

    def test_sends_to_alerts_topic_keyed_by_kind(self):
        conn, producer = FakeConn(), FakeProducer()
        raise_one(conn, producer)
        self.assertEqual(len(producer.messages), 1)
        topic, key, value = producer.messages[0]
        self.assertEqual(topic, topics.ALERTS_TOPIC)
        self.assertEqual(key, "consumer_lag")
        body = json.loads(value)
        self.assertEqual(body["alert_id"], 7)
        self.assertEqual(body["raised_at"], RAISED_AT.isoformat())
        self.assertEqual(body["subject"], "team02-validate")

    def test_logs_one_alert_line(self):
        alert, lines = raise_one(FakeConn(), FakeProducer())
        self.assertEqual(len(lines), 1)
        logged = json.loads(lines[0])
        self.assertEqual(logged["msg"], "ALERT")
        self.assertEqual(logged["alert_id"], alert["alert_id"])

    def test_unconfirmed_kafka_is_logged_not_raised(self):
        _, lines = raise_one(FakeConn(), FakeProducer(unconfirmed=1))
        self.assertEqual(len(lines), 2)
        self.assertIn("did not confirm", json.loads(lines[1])["msg"])

    def test_unknown_kind_is_refused_before_any_write(self):
        conn, producer = FakeConn(), FakeProducer()
        with self.assertRaises(ValueError):
            raise_one(conn, producer, kind="disk_full")
        self.assertEqual(conn.calls, [])
        self.assertEqual(producer.messages, [])

    def test_kinds_match_schema_check(self):
        path = os.path.join(os.path.dirname(__file__), "..", "k8s", "schema.sql")
        with open(path) as f:
            schema = f.read()
        for kind in alerts.KINDS:
            self.assertIn(f"'{kind}'", schema)

    def test_details_default_to_empty_object(self):
        conn = FakeConn()
        alert, _ = raise_one(conn, FakeProducer(), details=None)
        self.assertEqual(alert["details"], {})
        self.assertEqual(json.loads(conn.calls[0][2][5]), {})

    def test_details_with_datetimes_are_stored_as_text(self):
        # Monitoring passes its window as datetimes; json.dumps alone refuses them.
        conn = FakeConn()
        raise_one(conn, FakeProducer(), details={"window": [RAISED_AT]})
        self.assertEqual(json.loads(conn.calls[0][2][5]),
                         {"window": [str(RAISED_AT)]})


if __name__ == "__main__":
    unittest.main()
