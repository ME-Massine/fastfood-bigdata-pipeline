"""Deterministic focused Part 6 runtime checks, never the Phase 4 recovery demo.

Every run retains a unique Kafka topic, lake prefix, checkpoints and local log.
Execute from /workspace/notebooks with no other Spark driver running.
"""
import argparse
import json
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from common.schemas import RESTAURANT_SCHEMA
from common.streaming import get_streaming_spark
from part5_streaming import stop_queries
from part6_pipeline import (inspect_gold, restaurant_reference, start_kpis,
                            start_silver)


def event(order, minute, status="CREATED", *, city="Casablanca", amount=100,
          courier="L-TEST-1", distance=1.9, restaurant=None):
    return {"order_id": order, "event_time": f"2026-12-30T12:{minute:02d}:00Z",
            "status": status, "city": city, "amount_mad": amount, "items_count": 1,
            "distance_km": distance, "courier_id": courier, "customer_id": "C-TEST",
            "restaurant_id": restaurant or ("R-001" if city == "Casablanca" else "R-071")}


def fixtures():
    valid = [event("A", 0), event("A", 4, "DELIVERED"),
             event("B", 2, amount=70, distance=2), event("B", 6, "CANCELLED", amount=70, distance=2),
             event("C", 12, amount=50, distance=5), event("C", 13, "DELIVERED", amount=50, distance=5),
             event("D", 1, city="Rabat", courier="L-TEST-2", amount=80, distance=5.1),
             event("D", 3, "DELIVERED", city="Rabat", courier="L-TEST-2", amount=80, distance=5.1),
             event("E", 5, city="Rabat", courier="L-TEST-2", amount=40),
             event("E", 7, "CANCELLED", city="Rabat", courier="L-TEST-2", amount=40),
             event("UNKNOWN", 9, restaurant="R-MISSING", courier=None)]
    invalid = ["{broken-json", dict(event("BAD-TIME", 0), event_time=None),
               event("BAD-AMOUNT", 0, amount=-1), event(" ", 0),
               event("BAD-DISTANCE", 0, distance=-1), event("BAD-STATUS", 0, "BOGUS"),
               event("BAD-CITY", 0, city="unknown"),
               dict(event("BAD-ITEMS", 0), items_count=0)]
    return valid, valid + [valid[1], valid[4]] + invalid


def rows(frame, *columns):
    return [r.asDict(recursive=True) for r in frame.orderBy(*columns).collect()]


def run(out):
    out.mkdir(parents=True, exist_ok=False)
    run_id = uuid.uuid4().hex
    root = f"s3a://lake/validation/part6/{run_id}"
    topic = f"part6-{run_id}"
    result = {"status": "RUNNING", "run_id": run_id, "topic": topic, "root": root,
              "started_utc": datetime.now(timezone.utc).isoformat(),
              "phase4_recovery": "NOT_RUN", "stages": []}

    def dump(name, value):
        (out / name).write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")

    spark = get_streaming_spark("FastFood-Partie6-validation")
    queries = []
    progress = []
    try:
        spark.sparkContext.setLogLevel("WARN")
        result["spark"] = spark.version
        result["workers"] = sorted(set(spark.sparkContext.parallelize(range(16), 16)
                                       .map(lambda _: __import__("socket").gethostname()).collect()))
        assert result["workers"] == ["spark-worker-1", "spark-worker-2"]
        # Isolated immutable static dimension; the canonical reference is not modified.
        reference = f"{root}/reference"
        ref_rows = [{"restaurant_id": "R-001", "name": "Test Casa", "city": "Casablanca",
                     "category": "marocain", "latitude": 33.6, "longitude": -7.6},
                    {"restaurant_id": "R-071", "name": "Test Rabat", "city": "Rabat",
                     "category": "pizza", "latitude": 34.0, "longitude": -6.8}]
        spark.createDataFrame(ref_rows, RESTAURANT_SCHEMA).coalesce(1).write.json(reference)
        restaurants = restaurant_reference(spark, reference)
        bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
        admin = AdminClient({"bootstrap.servers": bootstrap})
        for future in admin.create_topics([NewTopic(topic, 3, 1)]).values():
            future.result(30)
        producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
        deliveries = []

        def send(payloads):
            errors = []
            def delivered(error, message):
                if error:
                    errors.append(str(error))
                else:
                    deliveries.append({"partition": message.partition(), "offset": message.offset(),
                                       "payload": message.value().decode()})
            for payload in payloads:
                text = payload if isinstance(payload, str) else json.dumps(payload)
                # One ordered partition makes micro-batch event time deterministic.
                producer.produce(topic, partition=0, value=text, on_delivery=delivered)
            assert producer.flush(30) == 0 and not errors, errors
            dump("inputs.json", deliveries)

        def finish(query):
            if query not in queries:
                queries.append(query)
            if not query.awaitTermination(150):
                raise TimeoutError(f"Timed out: {query.name}")
            if query.exception():
                raise query.exception()
            entry = {"name": query.name, "id": str(query.id),
                     "run_id": str(query.runId), "progress": query.recentProgress}
            progress.append(entry)
            dump("progress.json", progress)
            return entry

        def stage(label, payloads):
            send(payloads)
            silver_progress = finish(start_silver(
                spark, restaurants, topic=topic, path=f"{root}/silver", checkpoint_root=f"{root}/cp",
                available_now=True))
            # Each aggregation owns a separate Silver reader and state store.
            kpis = start_kpis(spark, silver=f"{root}/silver", gold=f"{root}/gold",
                              sliding=f"{root}/sliding", sessions=f"{root}/sessions",
                              checkpoint_root=f"{root}/cp", available_now=True)
            queries.extend(kpis)
            for q in kpis:
                finish(q)
            silver = spark.read.parquet(f"{root}/silver")
            state = [op for p in silver_progress["progress"] for op in p["stateOperators"]]
            info = {"label": label, "silver_rows": silver.count(),
                    "watermarks": [p.get("eventTime", {}).get("watermark")
                                   for p in silver_progress["progress"]],
                    "dedup_state": state}
            result["stages"].append(info)
            dump("validation.json", result)
            print("PART6_STAGE " + json.dumps(info, default=str), flush=True)
            return silver

        valid, initial = fixtures()
        initial_silver = stage("initial", initial)
        assert initial_silver.count() == 11
        actual_keys = {(r.order_id, r.status) for r in initial_silver.select("order_id", "status").collect()}
        assert actual_keys == {(r["order_id"], r["status"]) for r in valid}
        assert initial_silver.select("topic", "partition", "offset").distinct().count() == 11
        assert initial_silver.filter("reference_status = 'unmatched'").count() == 1
        assert initial_silver.filter("reference_status = 'matched'").count() == 10
        assert initial_silver.filter("order_id = 'A'").select("restaurant_name").first()[0] == "Test Casa"
        bands = {r.distance_km: r.distance_band for r in initial_silver.select("distance_km", "distance_band").collect()}
        assert bands == {1.9: "court", 2.0: "moyen", 5.0: "moyen", 5.1: "long"}, bands
        files = initial_silver.inputFiles()
        assert all("/city=" in f and "/date=2026-12-30/" in f for f in files), files
        dump("silver-files.json", files)
        dump("silver-initial.json", rows(initial_silver, "order_id", "status"))
        # Finalization is event-time driven; wall-clock waiting is unnecessary.
        stage("advance_1240", [event("ADVANCE", 40, courier="L-CLOCK")])
        gold, history = inspect_gold(spark, f"{root}/gold")
        actual = rows(gold, "window_start", "city")
        assert len(actual) == 3, actual
        expected = {("Casablanca", "12:00"): (3, 5, 1, 100),
                    ("Casablanca", "12:10"): (1, 2, 1, 50),
                    ("Rabat", "12:00"): (2, 4, 1, 80)}
        for r in actual:
            assert (r["order_count"], r["event_count"], r["delivered_count"], r["revenue_mad"]) == expected[
                (r["city"], str(r["window_start"])[11:16])], r
        dump("gold-batch.json", actual)
        dump("delta-history.json", rows(history, "version"))
        assert history.filter("operation = 'STREAMING UPDATE'").count() >= 1
        slide = spark.read.parquet(f"{root}/sliding")
        sliding_rows = rows(slide, "window_start", "city")
        # Half-open windows; each event belongs to two sliding windows.
        expected_slide = {("Casablanca", "11:55"): (0, 1, 0.0),
                          ("Casablanca", "12:00"): (1, 2, 0.5),
                          ("Casablanca", "12:05"): (1, 2, 0.5),
                          ("Casablanca", "12:10"): (0, 1, 0.0),
                          ("Rabat", "11:55"): (0, 1, 0.0),
                          ("Rabat", "12:00"): (1, 2, 0.5),
                          ("Rabat", "12:05"): (1, 1, 1.0)}
        assert len(sliding_rows) == len(expected_slide), sliding_rows
        for r in sliding_rows:
            assert (r["cancelled_count"], r["terminal_count"], r["cancellation_rate"]) == expected_slide[
                (r["city"], str(r["window_start"])[11:16])], r
        dump("sliding-batch.json", sliding_rows)
        sessions = rows(spark.read.parquet(f"{root}/sessions"), "courier_id", "session_start")
        assert [(r["courier_id"], r["event_count"], r["observed_duration_seconds"], r["session_span_seconds"])
                for r in sessions] == [("L-TEST-1", 4, 360, 660),
                                       ("L-TEST-1", 2, 60, 360), ("L-TEST-2", 4, 360, 660)], sessions
        assert all(r["inactivity_gap_seconds"] == 300 for r in sessions)
        dump("sessions-batch.json", sessions)
        # A new timestamp does not evict A's key; old data is rejected, a fresh
        # within-watermark event is accepted. This is not a recovery demonstration.
        final_silver = stage("late_and_repeated_key", [event("TOO-LATE", 25),
                              event("WITHIN", 35), event("A", 36, "DELIVERED")])
        assert final_silver.count() == 13
        assert final_silver.filter("order_id = 'TOO-LATE'").count() == 0
        assert final_silver.filter("order_id = 'WITHIN'").count() == 1
        assert final_silver.filter("order_id = 'A' AND status = 'DELIVERED'").count() == 1
        assert sum(op["numRowsDroppedByWatermark"] for op in result["stages"][-1]["dedup_state"]) == 1
        assert sum(op["numRowsRemoved"] for s in result["stages"] for op in s["dedup_state"]) == 0
        assert spark.read.format("delta").load(f"{root}/gold").count() == 3
        # Durable checkpoints for all four independently stateful stages.
        jvm = spark.sparkContext._jvm
        cps = {}
        for name in ("silver", "tumbling_gold", "sliding", "sessions"):
            cp = f"{root}/cp/part6_{name}"
            for child in ("offsets", "commits", "state"):
                p = jvm.org.apache.hadoop.fs.Path(f"{cp}/{child}")
                assert p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(p), str(p)
            cps[name] = cp
        result.update(status="PASS", initial_kafka_rows=len(initial), initial_valid_unique_rows=11,
                      initial_invalid_rows=8, initial_duplicates=2, final_silver_rows=13,
                      gold_rows=3, sliding_rows=7, session_rows=3, revenue_mad=230,
                      checkpoints=cps, dedup_evicted_rows=0, late_dropped_rows=1,
                      metrics="orders=CREATED; revenue=DELIVERED; cancellations/terminal events",
                      isolated_test_paths=True)
    except BaseException as exc:
        result.update(status="FAIL", error=repr(exc))
        raise
    finally:
        stop_queries(queries)
        result["finished_utc"] = datetime.now(timezone.utc).isoformat()
        dump("validation.json", result)
        spark.stop()
        print("PART6_RESULT " + json.dumps(result, default=str), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("results/part6") / uuid.uuid4().hex)
    args = parser.parse_args()
    run(args.output)
