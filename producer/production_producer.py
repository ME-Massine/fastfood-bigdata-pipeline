"""Restart-safe Kafka entrypoint for Part 6; legacy producer.py stays unchanged.

Each launch receives a UUID namespace. All statuses and injected duplicates of
an order retain the same ID. Use producer.py for the original CLI and file mode.
"""
import argparse
import os
import uuid
from pathlib import Path

from producer import OrderSimulator, load_restaurants, run_kafka


class ProductionSimulator(OrderSimulator):
    def __init__(self, restaurants, seed, *, run_id=None):
        super().__init__(restaurants, seed)
        self.run_id = run_id or uuid.uuid4().hex

    def new_order(self, created_ts, time_scale=1.0):
        events = super().new_order(created_ts, time_scale)
        for _, event in events:
            event["order_id"] = f"{self.run_id}-{event['order_id']}"
        return events


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--n", type=int, default=0)
    parser.add_argument("--time-scale", type=float, default=10)
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--restaurants", default=str(Path(__file__).resolve().parents[1]
                                                   / "data" / "restaurants.json"))
    args = parser.parse_args()
    if args.rate <= 0 or args.time_scale <= 0 or args.n < 0:
        parser.error("rate/time-scale must be positive; n must be >= 0")
    sim = ProductionSimulator(load_restaurants(args.restaurants), args.seed)
    print(f"Production run namespace: {sim.run_id}", flush=True)
    run_kafka(sim, args.rate, args.bootstrap, args.topic, args.n, args.time_scale)


if __name__ == "__main__":
    main()
