"""Fast unit tests for subscription filter/count helpers and state."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nonodb_worker.subscriptions import (  # noqa: E402
    _count_matches,
    _matches_filter,
)


class FilterTests(unittest.TestCase):
    def test_scalar_dotted_and_range_operators(self) -> None:
        doc = {"status": "paid", "total": 150, "customer": {"tier": "gold"}}
        self.assertTrue(_matches_filter(doc, {"status": "paid"}))
        self.assertTrue(_matches_filter(doc, {"customer.tier": "gold"}))
        self.assertTrue(_matches_filter(doc, {"total": {"$gte": 100, "$lt": 200}}))
        self.assertFalse(_matches_filter(doc, {"total": {"$gt": 200}}))
        self.assertFalse(_matches_filter(doc, {"missing": {"$exists": True}}))
        self.assertTrue(_matches_filter(doc, {"missing": {"$exists": False}}))

    def test_logical_and_array_operators(self) -> None:
        doc = {"status": "paid", "tags": ["a", "b"], "items": [{"qty": 2}]}
        self.assertTrue(_matches_filter(doc, {"$or": [{"status": "new"}, {"status": "paid"}]}))
        self.assertTrue(_matches_filter(doc, {"$and": [{"status": "paid"}, {"tags": "b"}]}))
        self.assertTrue(_matches_filter(doc, {"tags": {"$all": ["a", "b"]}}))
        self.assertTrue(_matches_filter(doc, {"tags": {"$size": 2}}))
        self.assertTrue(_matches_filter(doc, {"items": {"$elemMatch": {"qty": {"$gt": 1}}}}))
        self.assertTrue(_matches_filter(doc, {"status": {"$not": {"$eq": "new"}}}))
        self.assertTrue(_matches_filter(doc, {"status": {"$regex": {"pattern": "^PA", "options": "i"}}}))

    def test_count_conditions(self) -> None:
        self.assertTrue(_count_matches({"gte": 4}, 4))
        self.assertFalse(_count_matches({"gte": 4}, 3))
        self.assertTrue(_count_matches({"eq": 4}, 4))
        self.assertTrue(_count_matches({}, 1))
        self.assertFalse(_count_matches({}, 0))


if __name__ == "__main__":
    unittest.main()
