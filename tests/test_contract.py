"""Unit tests for app/contract.py, including change request CR-2026-12.

Run: python -B -m unittest discover -s tests -v
"""

import copy
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

import contract  # noqa: E402

SYMPTOM_1_0 = {
    "event_type": "symptom_report",
    "timestamp": "2026-12-03T20:00:00+00:00",
    "patient_id": "P1",
    "age": 30,
    "region": "Boston",
    "symptoms": ["wobbly_knees"],
    "duration_days": 2,
    "severity": "mild",
    "suspected_pathogen": "Zorbovian Sniffles",
    "available_beds": 384,
    "reported_via": "web_portal",
    "source": "event-generator",
    "schema_version": "1.0",
}
SYMPTOM_1_1 = dict(SYMPTOM_1_0, symptom_report_id="SR100000", schema_version="1.1")


class SchemaVersionTest(unittest.TestCase):
    def test_accepts_every_minor_version_of_1(self):
        for version in ("1.0", "1.1", "1.7", "1.10"):
            event = dict(SYMPTOM_1_0, schema_version=version)
            self.assertEqual(contract.validate(event), [], version)

    def test_rejects_other_major_versions_and_junk(self):
        for version in ("2.0", "0.9", "1", "1.", "1.x", "v1.1", " 1.1"):
            event = dict(SYMPTOM_1_0, schema_version=version)
            self.assertIn("schema_version must be '1.x'", contract.validate(event), version)


class SymptomReportIdTest(unittest.TestCase):
    def test_reports_with_and_without_the_id_are_valid(self):
        self.assertEqual(contract.validate(SYMPTOM_1_0), [])
        self.assertEqual(contract.validate(SYMPTOM_1_1), [])

    def test_id_must_be_a_non_empty_string_when_present(self):
        for bad in ("", "  ", None, 123):
            event = dict(SYMPTOM_1_1, symptom_report_id=bad)
            self.assertIn("symptom_report_id must be string when present",
                          contract.validate(event), repr(bad))

    def test_identity_uses_the_id_when_present(self):
        self.assertEqual(json.loads(contract.identity(SYMPTOM_1_1)),
                         ["symptom_report", "SR100000"])

    def test_identity_without_the_id_is_unchanged(self):
        self.assertEqual(json.loads(contract.identity(SYMPTOM_1_0)),
                         ["symptom_report", "P1", "2026-12-03T20:00:00+00:00"])

    def test_a_resent_report_has_the_same_identity(self):
        resent = copy.deepcopy(SYMPTOM_1_1)
        resent["timestamp"] = "2026-12-03T20:05:00+00:00"  # resent later
        self.assertEqual(contract.identity(resent), contract.identity(SYMPTOM_1_1))

    def test_other_event_types_ignore_the_field(self):
        visit = {
            "event_type": "vaccination", "timestamp": "2026-12-03T20:00:00+00:00",
            "vaccination_id": "VAC1", "patient_id": "P1", "age": 30, "region": "Boston",
            "vaccine_type": "x", "dose_number": 1, "administered_at": "clinic",
            "healthcare_provider_id": "HP1", "lot_number": "LOT1",
            "adverse_reaction": False, "adverse_reaction_type": None,
            "source": "event-generator", "schema_version": "1.0",
        }
        self.assertEqual(json.loads(contract.identity(visit)), ["vaccination", "VAC1"])

    def test_enrich_uses_the_new_identity(self):
        enriched = contract.enrich(SYMPTOM_1_1, "run-1")
        self.assertEqual(enriched["event_id"], contract.identity(SYMPTOM_1_1))
        self.assertEqual(enriched["schema_version"], "1.1")


if __name__ == "__main__":
    unittest.main()
