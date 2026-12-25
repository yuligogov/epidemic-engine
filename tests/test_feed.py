"""The demo feed must follow the same contract as the class feed did."""

import json
import sys
import unittest
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "app"), str(ROOT / "demo")]

import contract
import feed

START = datetime(2026, 12, 1, tzinfo=timezone.utc)


class FeedTests(unittest.TestCase):
    def setUp(self):
        self.feed = feed.Feed(START)

    def test_clean_events_pass_the_contract_and_cover_every_type(self):
        events = [e for h in range(6) for e in self.feed.hour(h)]
        self.assertEqual([contract.validate(e) for e in events], [[]] * len(events))
        self.assertEqual({e["event_type"] for e in events}, set(feed.EVENT_MIX))

    def test_no_two_live_events_share_an_id(self):
        live = range(feed.HISTORY_HOURS, feed.HISTORY_HOURS + feed.LIVE_HOURS)
        ids = [contract.identity(e) for h in live for e in self.feed.hour(h)]
        self.assertEqual(len(ids), len(set(ids)))

    def test_same_seed_gives_same_events(self):
        self.assertEqual(self.feed.hour(3), feed.Feed(START).hour(3))

    def test_raw_messages_include_broken_and_duplicate_events(self):
        seen, broken = Counter(), 0
        for hour in range(12):
            for value in self.feed.live_messages(hour):
                try:
                    event = json.loads(value)
                except ValueError:
                    broken += 1
                    continue
                if contract.validate(event):
                    broken += 1
                else:
                    seen[contract.identity(event)] += 1
        self.assertGreater(broken, 0)
        self.assertGreater(max(seen.values()), 1)

    def test_every_status_happens_in_history(self):
        statuses = Counter(s["status"] for h in range(14 * 24)
                           for s in self.feed.statuses(h, live=False))
        self.assertTrue(all(statuses[s] > 100 for s in ("LOW", "WATCH", "ALERT")), statuses)

    def test_outage_keeps_only_part_of_the_hour(self):
        self.assertLess(len(self.feed.hour(1, share=0.02)), 0.03 * len(self.feed.hour(1)))


if __name__ == "__main__":
    unittest.main()
