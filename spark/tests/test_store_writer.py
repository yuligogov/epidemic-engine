import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
from store_writer import merge_sql, region_state, write_redis


class FakeRedis:
    """Just enough of redis.Redis for write_redis."""

    def __init__(self, data=None):
        self.data = data or {}

    def scan_iter(self, pattern):
        prefix = pattern.rstrip("*")
        return [key for key in self.data if key.startswith(prefix)]

    def pipeline(self, transaction):
        return self

    def delete(self, key):
        self.data.pop(key, None)

    def hset(self, key, field, value):
        self.data.setdefault(key, {})[field] = value

    def zadd(self, key, mapping):
        self.data.setdefault(key, {}).update(mapping)

    def execute(self):
        pass


class MergeSqlTests(unittest.TestCase):
    def test_merge_updates_values_on_key_conflict(self):
        sql = merge_sql("event_counts_hourly")
        self.assertIn("FROM event_counts_hourly_staging", sql)
        self.assertIn("ON CONFLICT (region, hour, event_type) DO UPDATE", sql)
        self.assertIn("events = EXCLUDED.events", sql)
        self.assertIn("hour::timestamptz", sql)

    def test_key_columns_are_not_updated(self):
        sql = merge_sql("region_severity_hourly")
        self.assertNotIn("region = EXCLUDED.region", sql)
        self.assertNotIn("hour = EXCLUDED.hour", sql)


class RegionStateTests(unittest.TestCase):
    def test_latest_hour_and_numbers_per_region(self):
        event_counts = [
            {"region": "Boston", "hour": "2026-11-10T01:00:00Z", "event_type": "vaccination", "events": 2},
            {"region": "Boston", "hour": "2026-11-10T02:00:00Z", "event_type": "vaccination", "events": 3},
            {"region": "Boston", "hour": "2026-11-10T02:00:00Z", "event_type": "clinic_visit", "events": 4},
            {"region": "Austin", "hour": "2026-11-10T01:00:00Z", "event_type": "vaccination", "events": 1},
        ]
        severity = [
            {"region": "Boston", "hour": "2026-11-10T02:00:00Z", "admissions_per_report": 0.5},
        ]
        bed_pressure = [
            {"region": "Boston", "hour": "2026-11-10T01:00:00Z", "min_beds": 3, "avg_beds": 4.0},
            {"region": "Boston", "hour": "2026-11-10T02:00:00Z", "min_beds": 7, "avg_beds": 8.333},
        ]

        state = region_state(event_counts, severity, bed_pressure)

        self.assertEqual(
            state["Boston"],
            {
                "latest_hour": "2026-11-10T02:00:00Z",
                "events_last_hour": 7,
                "admissions_per_report": 0.5,
                "min_beds": 7,
                "avg_beds": 8.33,
            },
        )
        # No severity or bed rows: only the event fields.
        self.assertEqual(
            state["Austin"],
            {"latest_hour": "2026-11-10T01:00:00Z", "events_last_hour": 1},
        )


class WriteRedisTests(unittest.TestCase):
    def test_rewrite_replaces_old_state(self):
        client = FakeRedis({
            "region:Old": {"min_beds": 1},
            "bed_pressure": {"Old": 1},
            "unrelated": "kept",
        })
        state = {
            "Boston": {"latest_hour": "2026-11-10T02:00:00Z", "events_last_hour": 7, "min_beds": 7},
            "Austin": {"latest_hour": "2026-11-10T01:00:00Z", "events_last_hour": 1},
        }

        write_redis(state, client)
        write_redis(state, client)  # a rerun leaves the same state

        self.assertNotIn("region:Old", client.data)
        self.assertEqual(client.data["bed_pressure"], {"Boston": 7})
        self.assertEqual(client.data["region:Boston"]["events_last_hour"], 7)
        self.assertEqual(client.data["unrelated"], "kept")


if __name__ == "__main__":
    unittest.main()
