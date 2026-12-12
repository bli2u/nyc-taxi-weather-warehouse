import unittest
from datetime import datetime, timezone
from src.transform.time_rules import local_to_utc


class TimeRulesTests(unittest.TestCase):
    def test_winter(self):
        self.assertEqual(
            local_to_utc(datetime(2024, 1, 8, 8)),
            (datetime(2024, 1, 8, 13, tzinfo=timezone.utc), None),
        )

    def test_spring_gap(self):
        self.assertEqual(
            local_to_utc(datetime(2024, 3, 10, 2, 30)),
            (None, "nonexistent_local_time"),
        )

    def test_fall_overlap(self):
        self.assertEqual(
            local_to_utc(datetime(2024, 11, 3, 1, 30)),
            (None, "ambiguous_local_time"),
        )
