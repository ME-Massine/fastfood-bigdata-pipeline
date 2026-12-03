"""FastFood.ma order event generator.

Every order goes through a small life cycle, one JSON event per state change:

    CREATED -> PICKED_UP -> DELIVERED        (~92 % of orders)
    CREATED -> CANCELLED                     (~8 %)

Realistic defects are injected on purpose:
  * ~5 % late events: the event arrives 1 to 15 minutes after its event_time
    (courier out of network), so the stream is out of order;
  * ~2 % duplicates: the same event (same order_id and same status) is sent twice.

Two modes:
  file   writes a history file (JSON Lines), e.g. for Parts 2-4
           python producer.py --mode file --n 50000 --output ../data/orders_history.jsonl
  kafka  publishes to the Kafka topic "orders" in real time, e.g. for Parts 5-6
           python producer.py --mode kafka --rate 20
"""
import argparse
import heapq
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITY_CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN"}
CITY_WEIGHTS = {"Casablanca": 40, "Rabat": 25, "Marrakech": 20, "Tanger": 15}
COURIERS_PER_CITY = {"Casablanca": 25, "Rabat": 15, "Marrakech": 12, "Tanger": 10}
# average price of one item, in MAD
ITEM_PRICE = {"pizza": 70, "tacos": 45, "burger": 55, "marocain": 80, "sushi": 110, "poulet": 60, "healthy": 75}
# share of orders per hour of the day (lunch and dinner peaks)
HOURLY_PROFILE = [1, 0.5, 0.3, 0.2, 0.2, 0.3, 0.6, 1.2, 1.8, 2, 2.5, 4.5,
                  8, 8.5, 6, 3, 2.5, 3, 4.5, 7.5, 9, 8, 5, 2.5]

CANCEL_RATE = 0.08
LATE_RATE = 0.05
DUPLICATE_RATE = 0.02
MAX_LATENESS_S = 15 * 60
N_CUSTOMERS = 4000


def iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_restaurants(path: str):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class OrderSimulator:
    """Builds orders and their life cycle events, with arrival delays."""

    def __init__(self, restaurants, seed: int):
        self.rng = random.Random(seed)
        self.order_seq = 0
        rng = self.rng

        # Restaurants per city, with a Zipf-like popularity (a few are very popular)
        self.by_city = {}
        for city in CITY_CODES:
            rs = [r for r in restaurants if r["city"] == city]
            rng.shuffle(rs)
            weights = [1.0 / (rank + 1) ** 0.9 for rank in range(len(rs))]
            self.by_city[city] = (rs, weights)

        # Customers live in one city and have 1 or 2 favourite categories
        cities = list(CITY_WEIGHTS)
        categories = list(ITEM_PRICE)
        self.customers = []
        for i in range(1, N_CUSTOMERS + 1):
            city = rng.choices(cities, weights=[CITY_WEIGHTS[c] for c in cities], k=1)[0]
            favs = rng.sample(categories, k=rng.choice([1, 2]))
            self.customers.append((f"C-{i:05d}", city, favs))
        # some customers order much more often than others
        self.customer_weights = [rng.paretovariate(1.5) for _ in self.customers]

    def _pick_restaurant(self, city, favs):
        rs, weights = self.by_city[city]
        if self.rng.random() < 0.65:  # usually one of the customer's favourite categories
            pool = [(r, w) for r, w in zip(rs, weights) if r["category"] in favs]
            if pool:
                return self.rng.choices([p[0] for p in pool], weights=[p[1] for p in pool], k=1)[0]
        return self.rng.choices(rs, weights=weights, k=1)[0]

    def new_order(self, created_ts: float, time_scale: float = 1.0):
        """Return the list of (arrival_ts, event) of one order.

        time_scale > 1 compresses the life cycle (useful for live demos);
        lateness and duplicates are never compressed.
        """
        rng = self.rng
        self.order_seq += 1
        customer_id, city, favs = rng.choices(self.customers, weights=self.customer_weights, k=1)[0]
        restaurant = self._pick_restaurant(city, favs)
        items = rng.choices([1, 2, 3, 4, 5, 6], weights=[20, 30, 25, 13, 8, 4], k=1)[0]
        unit = ITEM_PRICE[restaurant["category"]]
        amount = sum(unit * rng.uniform(0.7, 1.3) for _ in range(items)) + rng.choice([9, 12, 15])
        distance = min(12.0, max(0.3, rng.lognormvariate(1.05, 0.6)))
        code = CITY_CODES[city]
        courier = f"L-{code}-{rng.randint(1, COURIERS_PER_CITY[city]):02d}"

        base = {
            "order_id": f"ORD-{self.order_seq:07d}",
            "restaurant_id": restaurant["restaurant_id"],
            "customer_id": customer_id,
            "city": city,
            "status": None,
            "amount_mad": round(amount, 2),
            "items_count": items,
            "distance_km": round(distance, 1),
            "courier_id": courier,
            "event_time": None,
        }

        timeline = [("CREATED", created_ts)]
        if rng.random() < CANCEL_RATE:
            timeline.append(("CANCELLED", created_ts + rng.uniform(2, 20) * 60 / time_scale))
        else:
            picked = created_ts + rng.uniform(8, 25) * 60 / time_scale
            delivered = picked + (4 + distance * rng.uniform(2.0, 3.5)) * 60 / time_scale
            timeline += [("PICKED_UP", picked), ("DELIVERED", delivered)]

        out = []
        for status, ts in timeline:
            event = dict(base, status=status, event_time=iso(ts))
            arrival = ts
            if rng.random() < LATE_RATE:
                arrival += rng.uniform(60, MAX_LATENESS_S)
            out.append((arrival, event))
            if rng.random() < DUPLICATE_RATE:
                out.append((arrival + rng.uniform(0.5, 5), dict(event)))
        return out

    def random_history_ts(self, start: datetime, days: int) -> float:
        day = self.rng.randrange(days)
        hour = self.rng.choices(range(24), weights=HOURLY_PROFILE, k=1)[0]
        ts = start + timedelta(days=day, hours=hour, seconds=self.rng.uniform(0, 3600))
        return ts.timestamp()


# ------------------------------------------------------------------ modes ----
def run_file(sim: OrderSimulator, n: int, output: str, days: int):
    end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=days)
    events = []
    # ~2.9 events per order: build a bit more than needed, keep the first n by arrival
    while len(events) < n * 1.05:
        events.extend(sim.new_order(sim.random_history_ts(start, days)))
    events.sort(key=lambda e: e[0])
    events = events[:n]

    out = Path(output)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8", newline="\n") as f:
        for _, event in events:
            f.write(json.dumps(event) + "\n")

    statuses = {}
    for _, e in events:
        statuses[e["status"]] = statuses.get(e["status"], 0) + 1
    keys = [(e["order_id"], e["status"]) for _, e in events]
    late = sum(1 for i in range(1, len(events))
               if events[i][1]["event_time"] < events[i - 1][1]["event_time"])
    print(f"{len(events)} events written to {out}")
    print(f"  period: {iso(start.timestamp())} -> {iso(end.timestamp())}")
    print(f"  by status: {statuses}")
    print(f"  duplicates (order_id, status): {len(keys) - len(set(keys))}")
    print(f"  out-of-order events: {late}")


def run_kafka(sim: OrderSimulator, rate: float, bootstrap: str, topic: str, n: int, time_scale: float):
    try:
        from confluent_kafka import Producer
    except ImportError:
        sys.exit("confluent-kafka is required for --mode kafka (pip install confluent-kafka)")

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20, "client.id": "fastfood-producer"})
    pending = []  # heap of (arrival_ts, seq, event)
    seq = 0
    sent = 0
    interval = 1.0 / rate
    print(f"Publishing to {bootstrap} topic '{topic}' at {rate} events/s "
          f"(time scale x{time_scale}, Ctrl+C to stop)")
    next_tick = time.time()
    try:
        while n <= 0 or sent < n:
            now = time.time()
            # nothing due yet: create new orders (their CREATED event is due now,
            # unless it was drawn as a late event)
            while not pending or pending[0][0] > now:
                for arrival, ev in sim.new_order(now, time_scale):
                    seq += 1
                    heapq.heappush(pending, (arrival, seq, ev))
            _, _, event = heapq.heappop(pending)
            producer.produce(topic, key=event["order_id"], value=json.dumps(event))
            producer.poll(0)
            sent += 1
            if sent % 200 == 0:
                print(f"  {sent} events sent, {len(pending)} pending", flush=True)
            next_tick += interval
            time.sleep(max(0.0, next_tick - time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        print(f"Stopped after {sent} events.")


def main():
    here = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=int, default=None,
                        help="file mode: number of events (default 50000); "
                             "kafka mode: stop after n events (default: never)")
    parser.add_argument("--output", default=str(here.parent / "data" / "orders_history.jsonl"))
    parser.add_argument("--days", type=int, default=30, help="file mode: length of the history")
    parser.add_argument("--rate", type=float, default=20, help="kafka mode: events per second")
    parser.add_argument("--time-scale", type=float, default=10,
                        help="kafka mode: speeds up the order life cycle (lateness is not scaled)")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--restaurants", default=str(here.parent / "data" / "restaurants.json"))
    parser.add_argument("--seed", type=int, default=2026)
    args = parser.parse_args()

    sim = OrderSimulator(load_restaurants(args.restaurants), args.seed)
    if args.mode == "file":
        run_file(sim, args.n or 50000, args.output, args.days)
    else:
        run_kafka(sim, args.rate, args.bootstrap, args.topic, args.n or 0, args.time_scale)


if __name__ == "__main__":
    main()
