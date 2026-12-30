"""Preserve legacy deterministic generation while isolating production restarts."""
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))
from producer import OrderSimulator, load_restaurants
from production_producer import ProductionSimulator


class ProductionProducerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.restaurants = load_restaurants(str(Path(__file__).resolve().parents[1]
                                              / "data" / "restaurants.json"))

    def test_two_restarts_have_disjoint_ids_and_identical_other_fields(self):
        first = ProductionSimulator(self.restaurants, 2026)
        second = ProductionSimulator(self.restaurants, 2026)
        a, b = first.new_order(1800000000), second.new_order(1800000000)
        self.assertTrue({e["order_id"] for _, e in a}.isdisjoint({e["order_id"] for _, e in b}))
        self.assertEqual([{k: v for k, v in e.items() if k != "order_id"} for _, e in a],
                         [{k: v for k, v in e.items() if k != "order_id"} for _, e in b])

    def test_all_statuses_and_injected_duplicates_keep_one_namespaced_id(self):
        with patch("producer.DUPLICATE_RATE", 1):
            sim = ProductionSimulator(self.restaurants, 2026, run_id="fixture")
            events = sim.new_order(1800000000)
        self.assertEqual({e["order_id"] for _, e in events}, {"fixture-ORD-0000001"})
        for status in {e["status"] for _, e in events}:
            duplicates = [e for _, e in events if e["status"] == status]
            self.assertEqual(len(duplicates), 2)
            self.assertEqual(duplicates[0], duplicates[1])

    def test_legacy_ids_rng_arrivals_and_fields_are_unchanged(self):
        legacy = OrderSimulator(self.restaurants, 2026)
        production = ProductionSimulator(self.restaurants, 2026, run_id="fixture")
        for i in range(10):
            a = legacy.new_order(1800000000 + i)
            b = production.new_order(1800000000 + i)
            for _, e in b:
                e["order_id"] = e["order_id"].removeprefix("fixture-")
            self.assertEqual(a, b)
            self.assertEqual({e["order_id"] for _, e in a}, {f"ORD-{i + 1:07d}"})


if __name__ == "__main__":
    unittest.main()
