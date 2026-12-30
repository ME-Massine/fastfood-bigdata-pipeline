"""Partie 6: Kafka -> Silver Parquet -> independent event-time KPI queries.

Run in a fresh driver: python part6_pipeline.py [--seconds 60].
Never share these checkpoints with Part 5 or another active driver.
"""
import argparse

from pyspark.sql import functions as F
from pyspark.sql.types import (DateType, IntegerType, LongType, StringType,
                               StructField, StructType)

from common.schemas import ORDER_SCHEMA, RESTAURANT_SCHEMA
from common.streaming import (CHECKPOINTS, GOLD, RESTAURANTS, SILVER, TRIGGER,
                              WATERMARK, get_streaming_spark, parse_orders,
                              read_orders)
from part5_streaming import save_progress, stop_queries

SLIDING = "s3a://lake/gold/cancellation_city_sliding/"
SESSIONS = "s3a://lake/gold/courier_sessions/"
SILVER_SCHEMA = StructType(list(ORDER_SCHEMA.fields) + [
    StructField("topic", StringType()), StructField("partition", IntegerType()),
    StructField("offset", LongType()), StructField("raw_json", StringType()),
    StructField("restaurant_name", StringType()), StructField("restaurant_city", StringType()),
    StructField("category", StringType()), StructField("reference_status", StringType()),
    StructField("distance_band", StringType()), StructField("date", DateType()),
])


def restaurant_reference(spark, path=RESTAURANTS):
    """Fail before starting if the static dimension could multiply source rows."""
    ref = spark.read.schema(RESTAURANT_SCHEMA).json(path).cache()
    if not ref.take(1) or ref.filter(
            F.col("restaurant_id").isNull() | (F.trim("restaurant_id") == "")).take(1):
        ref.unpersist()
        raise ValueError("Restaurant reference is empty or has invalid IDs")
    if ref.groupBy("restaurant_id").count().filter("count > 1").take(1):
        ref.unpersist()
        raise ValueError("Restaurant reference IDs must be unique")
    return ref.select("restaurant_id", F.col("name").alias("restaurant_name"),
                      F.col("city").alias("restaurant_city"), "category")


def clean_orders(orders):
    # Validate before watermarking: invalid timestamps must not advance event time.
    valid = (F.col("order_id").isNotNull() & (F.trim("order_id") != "")
             & F.col("event_time").isNotNull()
             & F.col("city").isin("Casablanca", "Rabat", "Marrakech", "Tanger")
             & F.col("status").isin("CREATED", "PICKED_UP", "DELIVERED", "CANCELLED")
             & (F.col("items_count") > 0))
    for name in ("amount_mad", "distance_km"):
        valid = (valid & F.col(name).isNotNull() & ~F.isnan(name)
                 & (F.col(name) >= 0) & (F.col(name) < float("inf")))
    return (orders.filter(valid).withWatermark("event_time", WATERMARK)
            # Required exact API. event_time is NOT a key: state cannot be
            # evicted by the watermark in Spark 3.5. See Part 6 documentation.
            .dropDuplicates(["order_id", "status"]))


def enrich_orders(orders, restaurants):
    enriched = orders.join(F.broadcast(restaurants), "restaurant_id", "left")
    return (enriched.withColumn("reference_status", F.when(
                F.col("restaurant_name").isNull(), "unmatched").when(
                F.col("city") != F.col("restaurant_city"), "city_mismatch").otherwise("matched"))
            .withColumn("distance_band", F.when(F.col("distance_km") < 2, "court")
                        .when(F.col("distance_km") <= 5, "moyen").otherwise("long"))
            .withColumn("date", F.to_date("event_time"))
            .select(*SILVER_SCHEMA.fieldNames()))


def silver_stream(spark, path=SILVER):
    # Persisting to Parquet cuts the stateful plan. Each consumer has its own
    # watermark and its own source offset log (Silver file discovery).
    return (spark.readStream.schema(SILVER_SCHEMA).parquet(path)
            .withWatermark("event_time", WATERMARK))


def tumbling_kpis(orders):
    # Count CREATED once: counting every status would count a life cycle 2-3 times.
    return (orders.groupBy("city", F.window("event_time", "10 minutes"))
            .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("order_count"),
                 F.count("*").alias("event_count"),
                 F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("delivered_count"),
                 F.sum(F.when(F.col("status") == "DELIVERED",
                              F.col("amount_mad").cast("decimal(18,2)"))
                       .otherwise(F.lit(0).cast("decimal(18,2)"))).alias("revenue_mad"))
            .select("city", F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "order_count", "event_count", "delivered_count", "revenue_mad"))


def sliding_cancellations(orders):
    # Keep non-terminal events until AFTER grouping so every valid event can
    # advance the watermark, including cities with no terminal events yet.
    return (orders.groupBy("city", F.window("event_time", "10 minutes", "5 minutes"))
            .agg(F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_count"),
                 F.sum(F.when(F.col("status").isin("DELIVERED", "CANCELLED"), 1)
                       .otherwise(0)).alias("terminal_count"))
            .withColumn("cancellation_rate", F.when(F.col("terminal_count") > 0,
                        F.col("cancelled_count") / F.col("terminal_count")))
            .select("city", F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"),
                    "cancelled_count", "terminal_count", "cancellation_rate"))


def courier_sessions(orders):
    return (orders.filter(F.col("courier_id").isNotNull() & (F.trim("courier_id") != ""))
            .groupBy("courier_id", F.session_window("event_time", "5 minutes").alias("session"))
            .agg(F.min("event_time").alias("first_event_time"),
                 F.max("event_time").alias("last_event_time"), F.count("*").alias("event_count"))
            .select("courier_id", F.col("session.start").alias("session_start"),
                    F.col("session.end").alias("session_end"),
                    "first_event_time", "last_event_time", "event_count")
            .withColumn("observed_duration_seconds", F.col("last_event_time").cast("long")
                        - F.col("first_event_time").cast("long"))
            .withColumn("inactivity_gap_seconds", F.lit(300))
            .withColumn("session_span_seconds", F.col("session_end").cast("long")
                        - F.col("session_start").cast("long")))


def start_sink(frame, *, name, path, checkpoint_root=CHECKPOINTS,
               fmt="parquet", partitions=(), available_now=False):
    writer = (frame.writeStream.queryName(f"part6_{name}").format(fmt).outputMode("append")
              .option("checkpointLocation", f"{checkpoint_root}/part6_{name}"))
    if partitions:
        writer = writer.partitionBy(*partitions)
    writer = (writer.trigger(availableNow=True) if available_now
              else writer.trigger(processingTime=TRIGGER))
    return writer.start(path)


def start_silver(spark, restaurants, *, topic="orders", path=SILVER,
                 checkpoint_root=CHECKPOINTS, available_now=False):
    orders = clean_orders(parse_orders(read_orders(spark, topic=topic)))
    return start_sink(enrich_orders(orders, restaurants), name="silver", path=path,
                      checkpoint_root=checkpoint_root, partitions=("city", "date"),
                      available_now=available_now)


def start_kpis(spark, *, silver=SILVER, gold=GOLD, sliding=SLIDING, sessions=SESSIONS,
               checkpoint_root=CHECKPOINTS, available_now=False):
    queries = []
    try:
        for name, transform, path, fmt in [
                ("tumbling_gold", tumbling_kpis, gold, "delta"),
                ("sliding", sliding_cancellations, sliding, "parquet"),
                ("sessions", courier_sessions, sessions, "parquet")]:
            queries.append(start_sink(transform(silver_stream(spark, silver)), name=name,
                                      path=path, fmt=fmt, checkpoint_root=checkpoint_root,
                                      available_now=available_now))
        return queries
    except BaseException:
        stop_queries(queries)
        raise


def inspect_gold(spark, path=GOLD):
    # path comes from the local operator, escaped for the SQL identifier.
    table = spark.read.format("delta").load(path)
    history = spark.sql(f"DESCRIBE HISTORY delta.`{path.replace('`', '``')}`")
    table.orderBy("window_start", "city").show(truncate=False)
    history.select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
    return table, history


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=0)
    parser.add_argument("--inspect-gold", action="store_true", help="batch read only; no streams")
    args = parser.parse_args()
    if args.seconds < 0:
        parser.error("--seconds must be >= 0")
    spark = get_streaming_spark("FastFood-Partie6")
    queries = []
    try:
        if args.inspect_gold:
            inspect_gold(spark)
            return
        restaurants = restaurant_reference(spark)
        queries.append(start_silver(spark, restaurants))
        # File source requires a directory even before the first Silver commit.
        path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(SILVER)
        path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).mkdirs(path)
        queries.extend(start_kpis(spark))
        spark.streams.awaitAnyTermination(args.seconds or None)
    except KeyboardInterrupt:
        pass
    finally:
        stop_queries(queries)
        if queries:
            save_progress(queries, "results/part6/session-progress.json")
        spark.stop()


if __name__ == "__main__":
    main()
