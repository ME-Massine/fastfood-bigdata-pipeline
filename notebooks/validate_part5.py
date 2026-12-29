"""Actual Part 5 integration checks; never delete topics, objects or volumes.

The live check uses orders and the assignment Bronze prefix. The watermark
experiment uses a unique topic and lake/validation/part5/<run-id>/ only.
No Part 6 deduplication, enrichment, windows, Silver or Gold is implemented.
"""
import json
import os
import subprocess
import sys
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import functions as F

from common.streaming import BRONZE, LAKE, WATERMARK, checkpoint, get_streaming_spark
from part5_streaming import orders_stream, save_progress, start_queries, stop_queries

OUT = Path("results/part5")


def dump(name, value):
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / name).write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")


def drain(query, timeout=150):
    # processAllAvailable has no timeout. Use its blocking call in a worker
    # thread and propagate driver errors; always stop queries in finally.
    import concurrent.futures
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        pool.submit(query.processAllAvailable).result(timeout=timeout)
    finally:
        pool.shutdown(wait=False)
    if query.exception():
        raise query.exception()


def kafka_snapshot(spark, topic):
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
            .option("subscribe", topic).option("startingOffsets", "earliest")
            .option("endingOffsets", "latest").load())


def live_check(spark):
    queries = start_queries(spark)
    try:
        print("LIVE_START: native console append + Bronze JSON + console complete; trigger=5 seconds", flush=True)
        # Wait until all three independent subscriptions have initialized.
        for q in queries:
            drain(q)
        command = [sys.executable, "/workspace/producer/producer.py", "--mode", "kafka",
                   "--rate", "20", "--n", "240", "--time-scale", "1000"]
        run = subprocess.run(command, capture_output=True, text=True, timeout=60)
        (OUT / "producer.txt").write_text(run.stdout + run.stderr, encoding="utf-8")
        print(run.stdout, flush=True)
        assert run.returncode == 0, run.stderr
        for q in queries:
            drain(q)
        save_progress(queries, OUT / "live-progress.json")
        # Batch Kafka and Bronze comparisons use (topic, partition, offset), so
        # business duplicates do not mask lost/duplicated source records.
        source = kafka_snapshot(spark, "orders")
        bronze = spark.read.json(BRONZE)
        source_rows = source.select("topic", "partition", "offset", F.col("value").cast("string")).collect()
        bronze_rows = bronze.select("topic", "partition", "offset", "raw_json").collect()
        assert Counter(tuple(r) for r in source_rows) == Counter(tuple(r) for r in bronze_rows)
        assert len(source_rows) >= 240
        assert bronze.filter(F.col("event_time").isNull() | F.col("order_id").isNull()).count() == 0
        # Compare actual console-state row count with an independent batch aggregate.
        counts = [r.asDict() for r in bronze.groupBy("city", "status").count().orderBy("city", "status").collect()]
        assert queries[2].lastProgress["stateOperators"][0]["numRowsTotal"] == len(counts)
        for q in queries:
            batches = [p for p in q.recentProgress if p["numInputRows"] > 0]
            assert len(batches) >= 2, (q.name, batches)
        result = {"producer_command": command, "producer_events": 240, "rate": 20,
                  "source_rows": len(source_rows), "bronze_rows": len(bronze_rows),
                  "offset_payload_multisets_equal": True, "counts": counts,
                  "data_batches": {q.name: [p["batchId"] for p in q.recentProgress if p["numInputRows"] > 0] for q in queries},
                  "bronze": BRONZE,
                  "checkpoints": [checkpoint("part5_" + n) for n in ("raw_console", "bronze_json", "city_status")]}
        print("LIVE_PASS " + json.dumps(result), flush=True)
        return result
    finally:
        stop_queries(queries)


def watermark_check(spark, run_id):
    topic = f"part5-watermark-{run_id}"
    root = f"{LAKE}/validation/part5/{run_id}"
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for future in admin.create_topics([NewTopic(topic, 3, 1)]).values():
        future.result(30)
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True})
    deliveries = []

    def send(name, event_time):
        event = {"order_id": name, "restaurant_id": "R-001", "customer_id": "C-P5",
                 "city": "Rabat", "status": "CREATED", "amount_mad": 100.0,
                 "items_count": 1, "distance_km": 2.5, "courier_id": "L-RAB-01",
                 "event_time": f"2026-12-29T{event_time}:00Z"}
        def delivered(error, message):
            assert error is None, str(error)
            deliveries.append({"order_id": name, "event_time": event["event_time"],
                               "partition": message.partition(), "offset": message.offset()})
        producer.produce(topic, partition=0, key=name, value=json.dumps(event), on_delivery=delivered)
        assert producer.flush(20) == 0
        print("SENT " + json.dumps(deliveries[-1]), flush=True)

    stream = orders_stream(spark, topic)
    # Exact timestamp grouping is ONLY an educational state/late-data probe.
    # No tumbling/sliding/session window or business KPI is produced.
    aggregate = stream.groupBy("event_time").count()
    queries = []
    stages = []
    try:
        queries.append((stream.writeStream.format("json").outputMode("append")
                        .queryName("part5_probe_bronze").option("checkpointLocation", f"{root}/cp/bronze")
                        .trigger(processingTime="1 second").start(f"{root}/bronze")))
        queries.append((aggregate.writeStream.format("memory").outputMode("append")
                        .queryName("part5_late_probe").option("checkpointLocation", f"{root}/cp/late")
                        .trigger(processingTime="1 second").start()))

        def stage(label):
            for q in queries:
                drain(q)
            progress = queries[1].recentProgress
            current = queries[1].lastProgress
            rows = [r.asDict() for r in spark.table("part5_late_probe").orderBy("event_time").collect()]
            state = {"stage": label, "watermark": current.get("eventTime", {}).get("watermark"),
                     "state": current["stateOperators"], "finalized_rows": rows,
                     "dropped_total": sum(op["numRowsDroppedByWatermark"] for p in progress for op in p["stateOperators"])}
            stages.append(state)
            print("WATERMARK_STAGE " + json.dumps(state, default=str), flush=True)
            spark.table("part5_late_probe").orderBy("event_time").show(truncate=False)
            return state

        send("SEED", "12:00")
        stage("seed")
        send("ADVANCE", "12:20")
        advanced = stage("advance_and_cleanup")
        assert advanced["watermark"] >= "2026-12-29T12:10:00.000Z"
        send("LATE_15_MIN", "12:05")  # 15 minutes behind the observed maximum.
        late = stage("late_15_minutes")
        assert late["dropped_total"] - advanced["dropped_total"] == 1
        send("WITHIN_5_MIN", "12:15")
        within = stage("within_5_minutes")
        assert within["dropped_total"] == late["dropped_total"]
        send("FINAL_ADVANCE", "12:40")
        final = stage("finalize")
        times = [str(r["event_time"])[11:16] for r in final["finalized_rows"]]
        assert times == ["12:00", "12:15", "12:20"], times
        raw = spark.read.json(f"{root}/bronze")
        assert raw.count() == 5 and raw.filter("order_id = 'LATE_15_MIN'").count() == 1
        save_progress(queries, OUT / "watermark-progress.json")
        dump("watermark-stages.json", stages)
        dump("watermark-inputs.json", deliveries)
        result = {"topic": topic, "root": root, "watermark_delay": WATERMARK,
                  "late_event_dropped_from_state": True, "late_event_preserved_in_bronze": True,
                  "within_5_minutes_finalized": True, "raw_rows": 5,
                  "finalized_times": times, "dropped_total": final["dropped_total"]}
        print("WATERMARK_PASS " + json.dumps(result), flush=True)
        return result
    finally:
        stop_queries(queries)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex
    result = {"run_id": run_id, "started_utc": datetime.now(timezone.utc).isoformat(), "status": "RUNNING"}
    spark = get_streaming_spark("FastFood-Partie5-validation")
    try:
        result["spark"] = spark.version
        result["live"] = live_check(spark)
        result["watermark"] = watermark_check(spark, run_id)
        result["status"] = "PASS"
    except BaseException as exc:
        result.update(status="FAIL", error=repr(exc))
        raise
    finally:
        result["finished_utc"] = datetime.now(timezone.utc).isoformat()
        dump("validation.json", result)
        spark.stop()
        print("PART5_RESULT " + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
