"""Partie 5 only: Kafka -> raw console / Bronze JSON / city-status console.

Run in /workspace/notebooks: python part5_streaming.py
Stop with Ctrl+C. Each sink owns a stable, distinct checkpoint on MinIO.
"""
import argparse
import json
from pathlib import Path

from common.streaming import (BRONZE, TRIGGER, WATERMARK, checkpoint,
                              get_streaming_spark, parse_orders, read_orders)


def orders_stream(spark, topic="orders"):
    return parse_orders(read_orders(spark, topic=topic)).withWatermark("event_time", WATERMARK)


def start_queries(spark, *, topic="orders", bronze=BRONZE, checkpoint_root=None):
    """Independent Kafka readers; no cache/foreachBatch or Part 6 transforms."""
    orders = orders_stream(spark, topic)

    def cp(name):
        return f"{checkpoint_root}/{name}" if checkpoint_root else checkpoint(f"part5_{name}")

    queries = []
    try:
        queries.append((orders.writeStream.queryName("part5_raw_console")
                        .format("console").outputMode("append")
                        .option("truncate", "false").option("numRows", 20)
                        .option("checkpointLocation", cp("raw_console"))
                        .trigger(processingTime=TRIGGER).start()))
        # raw_json preserves the original Kafka payload (including unknown fields
        # or malformed JSON); typed fields and Kafka offsets accompany it.
        queries.append((orders.writeStream.queryName("part5_bronze_json")
                        .format("json").outputMode("append")
                        .option("checkpointLocation", cp("bronze_json"))
                        .trigger(processingTime=TRIGGER).start(bronze)))
        queries.append((orders.groupBy("city", "status").count().writeStream
                        .queryName("part5_city_status").format("console")
                        .outputMode("complete").option("truncate", "false")
                        .option("numRows", 100)
                        .option("checkpointLocation", cp("city_status"))
                        .trigger(processingTime=TRIGGER).start()))
        return queries
    except BaseException:
        stop_queries(queries)
        raise


def stop_queries(queries):
    for query in reversed(queries):
        if query.isActive:
            query.stop()


def save_progress(queries, destination):
    path = Path(destination)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({q.name: q.recentProgress for q in queries}, indent=2) + "\n",
                    encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=0, help="0: run until Ctrl+C")
    args = parser.parse_args()
    if args.seconds < 0:
        parser.error("--seconds must be >= 0")
    spark = get_streaming_spark("FastFood-Partie5")
    queries = []
    try:
        queries = start_queries(spark)
        spark.streams.awaitAnyTermination(args.seconds or None)
    except KeyboardInterrupt:
        pass
    finally:
        stop_queries(queries)
        save_progress(queries, "results/part5/session-progress.json")
        spark.stop()


if __name__ == "__main__":
    main()
