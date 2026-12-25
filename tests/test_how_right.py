"""PostgreSQL regression tests for the actual how_right.sql query.

Set HOW_RIGHT_PSQL to a psql command for a disposable test database, e.g.
HOW_RIGHT_PSQL='psql postgresql://localhost/testdb' python -m unittest discover -s tests -p test_how_right.py -v
Only temporary tables/views are created, inside a rolled-back transaction.
"""
import json
import os
from pathlib import Path
import shlex
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]
COMMAND = os.environ.get('HOW_RIGHT_PSQL')
QUERY = '\n'.join(line for line in (ROOT / 'queries/how_right.sql').read_text().splitlines()
                  if not line.lstrip().startswith('--'))
REPORTS = [part.strip() for part in QUERY.split(';') if part.strip()]

FIXTURE = """
BEGIN;
CREATE TEMP TABLE decisions (
 region text, hour timestamptz, decision text, model_version text,
 PRIMARY KEY(region, hour)
);
CREATE TEMP TABLE outbreak_status (
 region text, hour timestamptz, status text, released_at timestamptz, source text,
 PRIMARY KEY(region, hour)
);
CREATE TEMP VIEW trusted_status AS
SELECT * FROM outbreak_status
WHERE source IS NULL OR source = 'staff'
 OR (source = 'ai' AND released_at <= now() - interval '24 hours');
INSERT INTO decisions VALUES
 ('Austin', '2026-11-20 01:00Z', 'LOW', 'v1'),
 ('Boston', '2026-11-20 01:00Z', 'ALERT', 'v1'),
 ('Austin', '2026-11-20 02:00Z', 'WATCH', 'v1'),
 ('Austin', '2026-11-20 03:00Z', 'LOW', 'v1'),
 ('Austin', '2026-11-20 04:00Z', 'LOW', 'v1'),
 ('Austin', '2026-11-20 05:00Z', 'ALERT', 'v1'),
 ('Austin', '2026-11-20 06:00Z', 'ALERT', 'v1'),
 ('Seattle', '2026-11-20 01:00Z', 'LOW', 'v2');
INSERT INTO outbreak_status VALUES
 ('Austin', '2026-11-20 01:00Z', 'LOW', now(), NULL),
 ('Boston', '2026-11-20 01:00Z', 'LOW', now(), 'staff'),
 ('Austin', '2026-11-20 02:00Z', 'WATCH', now(), 'staff'),
 ('Austin', '2026-11-20 03:00Z', 'ALERT', now(), 'staff'),
 ('Austin', '2026-11-20 05:00Z', 'ALERT', now() - interval '1 hour', 'ai'),
 ('Austin', '2026-11-20 06:00Z', 'ALERT', now() - interval '25 hours', 'ai'),
 ('Seattle', '2026-11-20 01:00Z', 'LOW', now(), 'staff');
"""

@unittest.skipUnless(COMMAND, 'set HOW_RIGHT_PSQL to run against PostgreSQL')
class HowRightTests(unittest.TestCase):
    def reports(self, mutation=''):
        sql = FIXTURE + mutation
        for report in REPORTS:
            sql += '\nSELECT row_to_json(result) FROM (' + report + ') result;\n'
        sql += 'ROLLBACK;'
        result = subprocess.run(shlex.split(COMMAND) + ['-X', '-q', '-A', '-t', '-v', 'ON_ERROR_STOP=1'],
                                input=sql, text=True, capture_output=True, check=True)
        rows = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
        return [r for r in rows if 'actual_status' in r], [r for r in rows if 'total_decisions' in r]

    def test_recall_and_coverage_use_region_and_hour(self):
        rows, coverage = self.reports()
        v1 = {r['actual_status']:r for r in rows if r['model_version']=='v1'}
        self.assertEqual([v1[s]['correct_pct'] for s in ('LOW','WATCH','ALERT')], [50,100,50])
        self.assertEqual([v1[s]['labeled_decisions'] for s in ('LOW','WATCH','ALERT')], [2,1,2])
        self.assertEqual(coverage[0]['evaluated_decisions'],5)
        self.assertEqual(coverage[0]['awaiting_trusted_status'],2)
        self.assertEqual(coverage[0]['total_decisions'],7)

    def test_absent_status_is_null_not_perfect(self):
        rows,_ = self.reports()
        for row in rows:
            if row['model_version']=='v2' and row['actual_status']!='LOW':
                self.assertEqual(row['labeled_decisions'],0)
                self.assertIsNone(row['correct_pct'])

    def test_staff_correction_changes_report_without_duplicate(self):
        rows,coverage = self.reports("""
UPDATE outbreak_status SET status='WATCH', source='staff', released_at=now()
WHERE region='Austin' AND hour='2026-11-20 05:00Z';
""")
        watch = next(r for r in rows if r['model_version']=='v1' and r['actual_status']=='WATCH')
        self.assertEqual(watch['correct_pct'],50)
        self.assertEqual(watch['labeled_decisions'],2)
        self.assertEqual(coverage[0]['evaluated_decisions'],6)
        self.assertEqual(coverage[0]['total_decisions'],7)

    def test_no_trusted_labels_waits_without_marking_wrong(self):
        rows,coverage = self.reports('DELETE FROM outbreak_status;')
        self.assertTrue(all(r['correct_pct'] is None and r['incorrect']==0 for r in rows))
        self.assertTrue(all(r['evaluated_decisions']==0 for r in coverage))
        self.assertEqual(coverage[0]['awaiting_trusted_status'],7)

    def test_no_decisions_returns_no_model_scores(self):
        rows,coverage = self.reports('DELETE FROM decisions;')
        self.assertEqual((rows,coverage),([],[]))

if __name__ == '__main__':
    unittest.main()
