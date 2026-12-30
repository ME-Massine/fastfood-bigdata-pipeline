"""Phase 4 only: real 120s ingestion interruption, reconciliation, persistence.

Uses unchanged Part 6 transformations on unique retained paths and a real
production_producer.py subprocess. Run --verify only after stopping this driver
and restarting Kafka/MinIO without removing volumes. Never deletes data.
"""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from common.schemas import RESTAURANT_SCHEMA
from common.streaming import RESTAURANTS, get_streaming_spark
from part5_streaming import stop_queries
from part6_pipeline import (inspect_gold, restaurant_reference, start_kpis,
                            start_silver)


def utc():
    return datetime.now(timezone.utc).isoformat()


def dump(out, name, value):
    path = out / name
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")
    tmp.replace(path)


def bootstrap():
    return os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")


def audit_consumer(group):
    return Consumer({"bootstrap.servers": bootstrap(), "group.id": group,
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "auto.offset.reset": "earliest"})


def kafka_ends(consumer, topic):
    return {str(p): consumer.get_watermark_offsets(TopicPartition(topic, p),
                                                  timeout=15, cached=False)[1]
            for p in range(3)}


def kafka_rows(topic, ends):
    consumer = audit_consumer("phase4-read-" + uuid.uuid4().hex)
    expected = sum(ends.values())
    result = []
    try:
        consumer.assign([TopicPartition(topic, p, 0) for p in range(3)])
        deadline = time.monotonic() + 90
        while len(result) < expected:
            if time.monotonic() > deadline:
                raise TimeoutError(f"Kafka audit read {len(result)} of {expected}")
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            if message.offset() < ends[str(message.partition())]:
                result.append({"topic": topic, "partition": message.partition(),
                               "offset": message.offset(),
                               "key": message.key().decode() if message.key() else None,
                               "raw_json": message.value().decode()})
        return sorted(result, key=lambda r: (r["partition"], r["offset"]))
    finally:
        consumer.close()


def text_file(spark, path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    stream = fs.open(p)
    try:
        return str(jvm.org.apache.commons.io.IOUtils.toString(stream, "UTF-8"))
    finally:
        stream.close()


def checkpoint_snapshot(spark, cp):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(cp)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    def numbers(folder):
        return sorted(int(s.getPath().getName()) for s in fs.listStatus(
            jvm.org.apache.hadoop.fs.Path(f"{cp}/{folder}"))
                      if s.getPath().getName().isdigit())
    commits = numbers("commits")
    offsets = numbers("offsets")
    last = commits[-1] if commits else None
    offset_text = text_file(spark, f"{cp}/offsets/{last}") if last is not None else None
    source_offsets = json.loads(offset_text.splitlines()[2]) if offset_text else None
    state = jvm.org.apache.hadoop.fs.Path(f"{cp}/state")
    assert fs.exists(state), f"Missing state: {cp}"
    return {"path": cp, "metadata": json.loads(text_file(spark, f"{cp}/metadata")),
            "commits": commits, "offset_batches": offsets, "last_committed_batch": last,
            "last_committed_offset_text": offset_text, "source_offsets": source_offsets,
            "last_commit_text": text_file(spark, f"{cp}/commits/{last}") if last is not None else None,
            "state_present": True}


def manifest(spark, root):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(root)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    iterator = fs.listFiles(p, True)
    result = {}
    while iterator.hasNext():
        item = iterator.next()
        result[str(item.getPath())] = item.getLen()
    return result


def frame_rows(frame, *sort):
    return [r.asDict(recursive=True) for r in frame.orderBy(*sort).collect()]


def frame_digest(frame):
    # Stable multiset digest, independent of file/task ordering and row order.
    values = sorted(frame.toJSON().collect())
    return {"rows": len(values), "sha256": hashlib.sha256("\n".join(values).encode()).hexdigest()}


def drain(query, timeout=180):
    import concurrent.futures
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        pool.submit(query.processAllAvailable).result(timeout=timeout)
    finally:
        pool.shutdown(wait=False)
    if query.exception():
        raise query.exception()


def wait_for(predicate, queries, description, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for query in queries:
            if query.exception():
                raise query.exception()
        if predicate():
            return
        time.sleep(1)
    raise TimeoutError(description)


def producer_start(out, topic, name, n=0):
    command = [sys.executable, "-u", "/workspace/producer/production_producer.py",
               "--topic", topic, "--rate", "20", "--time-scale", "1000", "--seed", "2026",
               "--n", str(n)]
    handle = (out / f"{name}.txt").open("x", encoding="utf-8")
    proc = subprocess.Popen(command, stdout=handle, stderr=subprocess.STDOUT)
    return {"process": proc, "handle": handle, "command": command, "started_utc": utc()}


def producer_stop(entry):
    proc = entry["process"]
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
    proc.wait(timeout=30)
    entry["handle"].close()
    assert proc.returncode == 0, proc.returncode


def independent_valid(event):
    # Independent Python oracle; do not invoke clean_orders/dropDuplicates.
    try:
        return (isinstance(event["order_id"], str) and bool(event["order_id"].strip())
                and datetime.fromisoformat(event["event_time"].replace("Z", "+00:00")) is not None
                and event["city"] in {"Casablanca", "Rabat", "Marrakech", "Tanger"}
                and event["status"] in {"CREATED", "PICKED_UP", "DELIVERED", "CANCELLED"}
                and isinstance(event["items_count"], int) and event["items_count"] > 0
                and all(math.isfinite(event[k]) and event[k] >= 0
                        for k in ("amount_mad", "distance_km")))
    except (KeyError, TypeError, ValueError):
        return False


def unique_expected(source):
    events = {}
    invalid = []
    duplicates = 0
    for row in source:
        try:
            event = json.loads(row["raw_json"])
        except ValueError:
            event = {}
        if not independent_valid(event):
            invalid.append(row)
            continue
        key = (event["order_id"], event["status"])
        if key in events:
            # Same-key producer events must have identical payloads; if they
            # differ, ordering across partitions is not a deterministic oracle.
            assert events[key][0] == event, (key, events[key], event)
            duplicates += 1
        else:
            events[key] = (event, row)
    return events, invalid, duplicates


def epoch(event):
    return int(datetime.fromisoformat(event["event_time"].replace("Z", "+00:00")).timestamp())


def reconcile_windows(spark, root, events, watermark):
    wm = int(datetime.fromisoformat(watermark.replace("Z", "+00:00")).timestamp())
    tumbling, sliding, sessions_by_courier = {}, {}, defaultdict(list)
    for event, _ in events.values():
        ts = epoch(event)
        city, status = event["city"], event["status"]
        start = ts // 600 * 600
        if start + 600 <= wm:
            row = tumbling.setdefault((city, start), [0, 0, 0, Decimal("0.00")])
            row[0] += status == "CREATED"
            row[1] += 1
            row[2] += status == "DELIVERED"
            if status == "DELIVERED":
                row[3] += Decimal(str(event["amount_mad"])).quantize(Decimal("0.01"))
        for start in (ts // 300 * 300 - 300, ts // 300 * 300):
            if start + 600 <= wm:
                row = sliding.setdefault((city, start), [0, 0])
                row[0] += status == "CANCELLED"
                row[1] += status in {"DELIVERED", "CANCELLED"}
        if event.get("courier_id"):
            sessions_by_courier[event["courier_id"]].append(ts)
    gold_rows = frame_rows(spark.read.format("delta").load(f"{root}/gold/kpi_city_10min"),
                           "window_start", "city")
    actual_gold = {(r["city"], int(r["window_start"].replace(tzinfo=timezone.utc).timestamp())):
                   [r["order_count"], r["event_count"], r["delivered_count"], r["revenue_mad"]]
                   for r in gold_rows}
    assert len(actual_gold) == len(gold_rows) and actual_gold == tumbling, (actual_gold, tumbling)
    sliding_rows = frame_rows(spark.read.parquet(f"{root}/gold/cancellation_city_sliding"),
                              "window_start", "city")
    actual_slide = {(r["city"], int(r["window_start"].replace(tzinfo=timezone.utc).timestamp())):
                    [r["cancelled_count"], r["terminal_count"]] for r in sliding_rows}
    assert len(actual_slide) == len(sliding_rows) and actual_slide == sliding
    for row in sliding_rows:
        expected = row["cancelled_count"] / row["terminal_count"] if row["terminal_count"] else None
        assert row["cancellation_rate"] == expected
    expected_sessions = []
    for courier, times in sessions_by_courier.items():
        first = last = count = None
        for ts in sorted(times):
            if first is None or ts > last + 300:
                if first is not None and last + 300 <= wm:
                    expected_sessions.append((courier, first, last, count, last - first, last - first + 300))
                first, last, count = ts, ts, 1
            else:
                last, count = ts, count + 1
        if first is not None and last + 300 <= wm:
            expected_sessions.append((courier, first, last, count, last - first, last - first + 300))
    session_rows = frame_rows(spark.read.parquet(f"{root}/gold/courier_sessions"),
                              "courier_id", "session_start")
    actual_sessions = [(r["courier_id"],
                        int(r["first_event_time"].replace(tzinfo=timezone.utc).timestamp()),
                        int(r["last_event_time"].replace(tzinfo=timezone.utc).timestamp()),
                        r["event_count"], r["observed_duration_seconds"], r["session_span_seconds"])
                       for r in session_rows]
    assert sorted(actual_sessions) == sorted(expected_sessions)
    assert all(r["inactivity_gap_seconds"] == 300 for r in session_rows)
    return {"gold": gold_rows, "sliding": sliding_rows, "sessions": session_rows,
            "gold_revenue_mad": str(sum((r["revenue_mad"] for r in gold_rows), Decimal(0))),
            "gold_orders": sum(r["order_count"] for r in gold_rows)}


def run(out):
    out.mkdir(parents=True, exist_ok=False)
    run_id = uuid.uuid4().hex
    root, topic = f"s3a://lake/validation/phase4/{run_id}", f"phase4-{run_id}"
    result = {"status": "RUNNING", "run_id": run_id, "root": root, "topic": topic,
              "started_utc": utc(), "producer_rate": 20, "phase5": "NOT_RUN"}
    dump(out, "validation.json", result)
    print("PHASE4_EVIDENCE_DIRECTORY " + str(out), flush=True)
    spark = get_streaming_spark("FastFood-Phase4-recovery")
    queries, producers, all_progress = [], [], []
    observer = audit_consumer(f"phase4-observer-{run_id}")
    result["observer_group"] = f"phase4-observer-{run_id}"
    try:
        spark.sparkContext.setLogLevel("WARN")
        admin = AdminClient({"bootstrap.servers": bootstrap()})
        for future in admin.create_topics([NewTopic(topic, 3, 1)]).values():
            future.result(30)
        reference = f"{root}/reference"
        spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS).coalesce(1).write.json(reference)
        restaurants = restaurant_reference(spark, reference)
        cp_root = f"{root}/checkpoints"
        silver_path = f"{root}/silver/orders_clean"
        cps = {name: f"{cp_root}/part6_{name}"
               for name in ("silver", "tumbling_gold", "sliding", "sessions")}
        result["checkpoints"] = cps
        publisher = Producer({"bootstrap.servers": bootstrap(), "enable.idempotence": True})
        sent = []
        def send(event, partition):
            errors = []
            def delivered(error, message):
                if error:
                    errors.append(str(error))
                else:
                    sent.append({"event": event, "partition": message.partition(), "offset": message.offset()})
            publisher.produce(topic, partition=partition, key=event["order_id"], value=json.dumps(event),
                              on_delivery=delivered)
            assert publisher.flush(20) == 0 and not errors, errors
            dump(out, "explicit-fixtures.json", sent)

        seed_time = (int(time.time()) // 600 - 3) * 600
        for i, (city, restaurant, terminal) in enumerate([
                ("Casablanca", "R-001", "DELIVERED"), ("Rabat", "R-071", "CANCELLED")]):
            for status, shift in [("CREATED", 30), (terminal, 120)]:
                event = {"order_id": f"SEED-{run_id}-{i}", "restaurant_id": restaurant,
                         "customer_id": "C-SEED", "city": city, "status": status,
                         "amount_mad": 100.0 if i == 0 else 70.0, "items_count": 1,
                         "distance_km": 2.5, "courier_id": f"L-SEED-{i}",
                         "event_time": datetime.fromtimestamp(seed_time + shift, timezone.utc).isoformat()}
                send(event, i)
        silver = start_silver(spark, restaurants, topic=topic, path=silver_path, checkpoint_root=cp_root)
        queries.append(silver)
        wait_for(lambda: silver.lastProgress and silver.lastProgress["numInputRows"] > 0,
                 queries, "seed ingestion")
        kpis = start_kpis(spark, silver=silver_path, gold=f"{root}/gold/kpi_city_10min",
                          sliding=f"{root}/gold/cancellation_city_sliding",
                          sessions=f"{root}/gold/courier_sessions", checkpoint_root=cp_root)
        queries.extend(kpis)
        first = producer_start(out, topic, "producer-first")
        producers.append(first)
        wait_for(lambda: sum(kafka_ends(observer, topic).values()) >= 244
                 and all(q.lastProgress for q in kpis), queries, "live input and KPI progress")
        wait_for(lambda: spark.read.format("delta").load(f"{root}/gold/kpi_city_10min").count() == 2,
                 queries, "finalized seed Gold", timeout=120)

        def capture(label):
            source = kafka_ends(observer, topic)
            cp = checkpoint_snapshot(spark, cps["silver"])
            info = {"label": label, "utc": utc(), "kafka_end_offsets": source,
                    "checkpoint": cp, "silver_rows": spark.read.parquet(silver_path).count(),
                    "gold_rows": spark.read.format("delta").load(f"{root}/gold/kpi_city_10min").count(),
                    "producer_alive": first["process"].poll() is None}
            dump(out, f"{label}.json", info)
            print("PHASE4_SNAPSHOT " + json.dumps(info, default=str), flush=True)
            return info

        result["live_before_stop"] = capture("live-before-stop")
        stop_requested = utc()
        silver.stop()
        stopped_at = time.monotonic()
        stopped_utc = utc()
        all_progress.append({"query": silver.name, "run_id": str(silver.runId),
                             "progress": silver.recentProgress})
        result["before"] = capture("stopped-before")
        committed_before = result["before"]["checkpoint"]["source_offsets"][topic]
        observer.assign([TopicPartition(topic, p, committed_before[str(p)]) for p in range(3)])
        observer.commit(offsets=[TopicPartition(topic, p, committed_before[str(p)]) for p in range(3)],
                        asynchronous=False)
        dump(out, "observer-commit.json", {"group": result["observer_group"], "offsets": committed_before,
                                            "purpose": "separate manual observer, NOT Spark offsets"})
        samples = []
        target = stopped_at + 120.0
        next_sample = stopped_at
        while time.monotonic() < target:
            assert first["process"].poll() is None, "Producer stopped during interruption"
            if time.monotonic() >= next_sample:
                sample = {"utc": utc(), "elapsed_seconds": time.monotonic() - stopped_at,
                          "kafka_end_offsets": kafka_ends(observer, topic), "producer_alive": True,
                          "ingestion_active": silver.isActive}
                samples.append(sample)
                dump(out, "interruption-samples.json", samples)
                print("PHASE4_INTERRUPTION " + json.dumps(sample), flush=True)
                next_sample = time.monotonic() + 15
            time.sleep(min(0.25, max(0, target - time.monotonic())))
        paused_ends = kafka_ends(observer, topic)
        unchanged = checkpoint_snapshot(spark, cps["silver"])
        assert unchanged == result["before"]["checkpoint"]
        restart_request_utc = utc()
        interruption = time.monotonic() - stopped_at
        assert interruption >= 120
        silver = start_silver(spark, restaurants, topic=topic, path=silver_path, checkpoint_root=cp_root)
        queries.append(silver)
        result["interruption"] = {"stop_requested_utc": stop_requested, "stopped_utc": stopped_utc,
                                  "restart_requested_utc": restart_request_utc,
                                  "inactive_seconds_before_restart_request": interruption,
                                  "restart_started_utc": utc(), "paused_kafka_end_offsets": paused_ends,
                                  "checkpoint_unchanged_while_stopped": True,
                                  "producer_alive_entire_interval": True,
                                  "new_kafka_records_during_pause": sum(paused_ends.values())
                                      - sum(result["before"]["kafka_end_offsets"].values())}
        assert str(silver.id) == result["before"]["checkpoint"]["metadata"]["id"]
        result["interruption"]["same_query_id"] = str(silver.id)
        result["interruption"]["new_run_id"] = str(silver.runId)
        dump(out, "validation.json", result)
        print("PHASE4_RESTART " + json.dumps(result["interruption"]), flush=True)
        def caught_up():
            if not silver.lastProgress:
                return False
            source = silver.lastProgress["sources"][0].get("endOffset", {}).get(topic, {})
            return all(source.get(str(p), -1) >= paused_ends[str(p)] for p in range(3))
        wait_for(caught_up, queries, "catch up with stopped-period backlog")
        result["caught_up"] = capture("caught-up")
        producer_stop(first)
        second = producer_start(out, topic, "producer-restarted", n=120)
        producers.append(second)
        second["process"].wait(timeout=45)
        producer_stop(second)
        drain(silver)
        for q in kpis:
            drain(q)
        result["after_catchup"] = capture("after-catchup")
        source = kafka_rows(topic, kafka_ends(observer, topic))
        events, invalid, duplicates = unique_expected(source)
        raw_source = out / "kafka-before-clock.jsonl"
        raw_source.write_text("\n".join(json.dumps(r) for r in source) + "\n", encoding="utf-8")
        actual = spark.read.parquet(silver_path)
        expected_provenance = Counter((r["topic"], r["partition"], r["offset"], r["raw_json"])
                                      for _, r in events.values())
        actual_provenance = Counter(tuple(r) for r in actual.select("topic", "partition", "offset", "raw_json").collect())
        assert actual_provenance == expected_provenance
        assert actual.count() == len(events)
        namespaces = []
        restart_check = []
        for name in ("producer-first", "producer-restarted"):
            log = (out / f"{name}.txt").read_text(encoding="utf-8")
            namespace = re.search(r"Production run namespace: ([0-9a-f]{32})", log).group(1)
            namespaces.append(namespace)
            payloads = [json.loads(r["raw_json"]) for r in source
                        if json.loads(r["raw_json"])["order_id"].startswith(namespace)]
            assert payloads and all(r["key"] == json.loads(r["raw_json"])["order_id"] for r in source
                                    if json.loads(r["raw_json"])["order_id"].startswith(namespace))
            restart_check.append({"namespace": namespace, "source_events": len(payloads),
                                  "order_ids": sorted({e["order_id"] for e in payloads})})
        assert namespaces[0] != namespaces[1]
        assert set(restart_check[0]["order_ids"]).isdisjoint(restart_check[1]["order_ids"])
        suffixes = [{x.split("-", 1)[1] for x in check["order_ids"]} for check in restart_check]
        assert "ORD-0000001" in suffixes[0] & suffixes[1]
        dump(out, "producer-restart.json", {"status": "PASS", "runs": restart_check,
                                             "overlapping_legacy_suffixes": sorted(suffixes[0] & suffixes[1]),
                                             "full_ids_disjoint": True})
        max_ts = max(epoch(e) for e, _ in events.values())
        clock = {"order_id": f"CLOCK-{run_id}", "restaurant_id": "R-001", "customer_id": "C-CLOCK",
                 "city": "Casablanca", "status": "CREATED", "amount_mad": 0.0, "items_count": 1,
                 "distance_km": 1.0, "courier_id": "L-CLOCK",
                 "event_time": datetime.fromtimestamp(max_ts + 1800, timezone.utc).isoformat()}
        send(clock, 2)
        drain(silver)
        for q in kpis:
            drain(q)
        result["final"] = capture("final")
        final_source = kafka_rows(topic, kafka_ends(observer, topic))
        events, invalid, duplicates = unique_expected(final_source)
        (out / "kafka-final.jsonl").write_text("\n".join(json.dumps(r) for r in final_source) + "\n", encoding="utf-8")
        final_silver = spark.read.parquet(silver_path)
        expected_provenance = Counter((r["topic"], r["partition"], r["offset"], r["raw_json"])
                                      for _, r in events.values())
        assert Counter(tuple(r) for r in final_silver.select("topic", "partition", "offset", "raw_json").collect()) == expected_provenance
        checkpoints = {name: checkpoint_snapshot(spark, path) for name, path in cps.items()}
        assert checkpoints["silver"]["source_offsets"][topic] == kafka_ends(observer, topic)
        wm = kpis[0].lastProgress["eventTime"]["watermark"]
        tables = reconcile_windows(spark, root, events, wm)
        for name in ("gold", "sliding", "sessions"):
            dump(out, f"{name}-rows.json", tables[name])
        for q in queries:
            all_progress.append({"query": q.name, "id": str(q.id), "run_id": str(q.runId),
                                 "progress": q.recentProgress})
        dump(out, "query-progress.json", all_progress)
        # Sum each ingestion run once, despite the old query's saved snapshot.
        ingestions = {p["run_id"]: p for p in all_progress if p["query"] == "part6_silver"}.values()
        dropped = sum(op["numRowsDroppedByWatermark"] for entry in ingestions
                      for p in entry["progress"] for op in p["stateOperators"])
        assert dropped == 0, dropped
        table, history = inspect_gold(spark, f"{root}/gold/kpi_city_10min")
        dump(out, "delta-history.json", frame_rows(history, "version"))
        stop_queries(queries)
        # Snapshot only after all writers are stopped, for infra restart comparison.
        durable = {"silver": frame_digest(final_silver), "gold": frame_digest(table),
                   "sliding": frame_digest(spark.read.parquet(f"{root}/gold/cancellation_city_sliding")),
                   "sessions": frame_digest(spark.read.parquet(f"{root}/gold/courier_sessions")),
                   "checkpoints": {name: checkpoint_snapshot(spark, path) for name, path in cps.items()},
                   "files": manifest(spark, root)}
        dump(out, "durable-before-restart.json", durable)
        result.update(status="PASS", persistence="PENDING_INFRA_RESTART", kafka_rows=len(final_source),
                      unique_valid_events=len(events), invalid_events=len(invalid), business_duplicates=duplicates,
                      silver_rows=durable["silver"]["rows"], unintended_missing_events=0,
                      unintended_duplicate_events=0, late_dropped_events=dropped,
                      gold_rows=len(tables["gold"]), gold_revenue_mad=tables["gold_revenue_mad"],
                      gold_orders=tables["gold_orders"], sliding_rows=len(tables["sliding"]),
                      session_rows=len(tables["sessions"]), final_watermark=wm,
                      excluded_unfinalized_clock_events=1, producer_restart="PASS")
    except BaseException as exc:
        result.update(status="FAIL", error=repr(exc))
        raise
    finally:
        for entry in producers:
            if entry["process"].poll() is None:
                try:
                    producer_stop(entry)
                except BaseException:
                    entry["process"].terminate()
            if not entry["handle"].closed:
                entry["handle"].close()
        stop_queries(queries)
        observer.close()
        result["finished_utc"] = utc()
        dump(out, "validation.json", result)
        spark.stop()
        print("PHASE4_RESULT " + json.dumps(result, default=str), flush=True)


def verify(out):
    result = json.loads((out / "validation.json").read_text(encoding="utf-8"))
    assert result["status"] == "PASS", result
    before = json.loads((out / "durable-before-restart.json").read_text(encoding="utf-8"))
    root, topic = result["root"], result["topic"]
    verdict = {"status": "RUNNING", "started_utc": utc(), "root": root}
    spark = get_streaming_spark("FastFood-Phase4-persistence-fresh-driver")
    queries = []
    try:
        after_files = manifest(spark, root)
        assert all(after_files.get(name) == length for name, length in before["files"].items())
        refs = restaurant_reference(spark, f"{root}/reference")
        cp_root = f"{root}/checkpoints"
        queries.append(start_silver(spark, refs, topic=topic, path=f"{root}/silver/orders_clean",
                                    checkpoint_root=cp_root, available_now=True))
        if not queries[0].awaitTermination(180):
            raise TimeoutError("persistence ingestion resume")
        queries.extend(start_kpis(spark, silver=f"{root}/silver/orders_clean",
                                   gold=f"{root}/gold/kpi_city_10min",
                                   sliding=f"{root}/gold/cancellation_city_sliding",
                                   sessions=f"{root}/gold/courier_sessions",
                                   checkpoint_root=cp_root, available_now=True))
        for q in queries:
            if not q.awaitTermination(180):
                raise TimeoutError(q.name)
            if q.exception():
                raise q.exception()
        digests = {"silver": frame_digest(spark.read.parquet(f"{root}/silver/orders_clean")),
                   "gold": frame_digest(spark.read.format("delta").load(f"{root}/gold/kpi_city_10min")),
                   "sliding": frame_digest(spark.read.parquet(f"{root}/gold/cancellation_city_sliding")),
                   "sessions": frame_digest(spark.read.parquet(f"{root}/gold/courier_sessions"))}
        assert all(digests[k] == before[k] for k in digests), digests
        cp_snapshots = {name: checkpoint_snapshot(spark, path) for name, path in result["checkpoints"].items()}
        assert all(cp_snapshots[n]["metadata"] == before["checkpoints"][n]["metadata"] for n in cp_snapshots)
        assert cp_snapshots["silver"]["source_offsets"] == before["checkpoints"]["silver"]["source_offsets"]
        for q in queries:
            name = q.name.removeprefix("part6_")
            assert str(q.id) == before["checkpoints"][name]["metadata"]["id"]
            assert sum(p["numInputRows"] for p in q.recentProgress) == 0
        consumer = audit_consumer("phase4-verify-" + uuid.uuid4().hex)
        try:
            ends = kafka_ends(consumer, topic)
        finally:
            consumer.close()
        assert ends == result["final"]["kafka_end_offsets"]
        table, history = inspect_gold(spark, f"{root}/gold/kpi_city_10min")
        dump(out, "persistence-history.json", frame_rows(history, "version"))
        verdict.update(status="PASS", tables=digests, kafka_end_offsets=ends,
                       checkpoint_query_ids_preserved=True, resumed_all_four_queries=True,
                       new_input_rows=0, pre_restart_files_preserved=len(before["files"]),
                       checkpoints=cp_snapshots)
    except BaseException as exc:
        verdict.update(status="FAIL", error=repr(exc))
        raise
    finally:
        stop_queries(queries)
        verdict["finished_utc"] = utc()
        dump(out, "persistence.json", verdict)
        spark.stop()
        print("PHASE4_PERSISTENCE " + json.dumps(verdict, default=str), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("results/phase4") / uuid.uuid4().hex)
    parser.add_argument("--verify", type=Path, help="existing successful recovery results folder")
    args = parser.parse_args()
    verify(args.verify) if args.verify else run(args.output)
