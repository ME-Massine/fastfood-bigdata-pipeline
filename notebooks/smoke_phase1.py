"""Phase 1 integration probe. Writes only unique smoke prefixes/topics.

Run from /workspace/notebooks: python smoke_phase1.py
After broker/MinIO recreation: python smoke_phase1.py --verify results/phase1-smoke.json
Existing lake objects and topics are never removed or overwritten.
"""
import argparse
import json
import os
import socket
import uuid
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from delta.tables import DeltaTable
from graphframes import GraphFrame
from pyspark.sql import functions as F

from common.spark_session import LAKE, get_spark
from common.streaming import get_streaming_spark, parse_orders, read_orders


def run(verify):
    if not verify:
        # Original Jalon 1 factory remains usable without Delta configuration.
        batch = get_spark("FastFood-Phase1-Jalon1-probe")
        assert batch.conf.get("spark.sql.extensions", "") == ""
        assert batch.range(10).count() == 10
        vertices = batch.createDataFrame([("a",), ("b",)], ["id"])
        edges = batch.createDataFrame([("a", "b")], ["src", "dst"])
        assert GraphFrame(vertices, edges).inDegrees.first().inDegree == 1
        batch.stop()

    spark = get_streaming_spark("FastFood-Phase1-connectors")
    try:
        assert spark.version == "3.5.3"
        hadoop = spark.sparkContext._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
        assert hadoop == "3.3.4", hadoop
        hosts = sorted(set(spark.sparkContext.parallelize(range(16), 16)
                           .map(lambda _: socket.gethostname()).collect()))
        assert hosts == ["spark-worker-1", "spark-worker-2"], hosts
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
        admin = AdminClient({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")})
        assert len(admin.list_topics("orders", timeout=20).topics["orders"].partitions) == 3
        if verify:
            result = json.loads(Path(verify).read_text())
            assert len(admin.list_topics(result["topic"], timeout=20).topics[result["topic"]].partitions) == 3
            assert spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092").option(
                "subscribe", result["topic"]).option("startingOffsets", "earliest").option(
                "endingOffsets", "latest").load().count() == 9
        else:
            run_id = uuid.uuid4().hex
            root = f"{LAKE}/smoke/phase1/{run_id}"
            result = {"run_id": run_id, "topic": f"phase1-smoke-{run_id}", "root": root}
            for future in admin.create_topics([NewTopic(result["topic"], 3, 1)]).values():
                future.result(30)
            spark.range(10).write.mode("errorifexists").parquet(f"{root}/parquet")
            producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True})
            errors = []

            def delivered(error, message):
                if error:
                    errors.append(str(error))

            for start, end in [(0, 6), (6, 9)]:
                for i in range(start, end):
                    payload = {"order_id": f"SMOKE-{run_id}-{i}", "status": "CREATED",
                               "event_time": "2026-12-29T12:00:00Z", "city": "Rabat",
                               "amount_mad": 100.0}
                    producer.produce(result["topic"], key=str(i), value=json.dumps(payload), on_delivery=delivered)
                assert producer.flush(30) == 0 and not errors, errors
                typed = parse_orders(read_orders(spark, topic=result["topic"]))
                query = (typed.writeStream.format("delta").outputMode("append")
                         .option("checkpointLocation", f"{root}/checkpoint")
                         .trigger(availableNow=True).start(f"{root}/delta"))
                if not query.awaitTermination(120):
                    query.stop()
                    raise RuntimeError("Kafka -> Delta probe timed out")
                assert spark.read.format("delta").load(f"{root}/delta").count() == end
            result.update(spark=spark.version, hadoop=hadoop, workers=hosts, rows=9)

        root = result["root"]
        assert spark.read.parquet(f"{root}/parquet").count() == 10
        delta = spark.read.format("delta").load(f"{root}/delta")
        assert delta.count() == delta.select("topic", "partition", "offset").distinct().count() == 9
        assert delta.filter(F.col("order_id").isNull() | F.col("event_time").isNull()).count() == 0
        history = spark.sql(f"DESCRIBE HISTORY delta.`{root}/delta`")
        assert history.count() >= 2
        assert DeltaTable.forPath(spark, f"{root}/delta").history().count() == history.count()
        history.select("version", "operation").show(truncate=False)
        # Verify durable source offsets are present on MinIO.
        jvm = spark.sparkContext._jvm
        path = jvm.org.apache.hadoop.fs.Path(f"{root}/checkpoint/offsets")
        assert path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(path)
        result["container_recreation_verified"] = bool(verify)
        Path("results").mkdir(exist_ok=True)
        Path("results/phase1-smoke.json").write_text(json.dumps(result, indent=2) + "\n")
        print("PHASE1_SMOKE_PASS " + json.dumps(result), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify")
    run(parser.parse_args().verify)
