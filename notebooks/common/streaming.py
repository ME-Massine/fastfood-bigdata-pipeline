"""Jalon 2 defaults; importing this module never starts a streaming query."""
import os
import re

from pyspark.sql import SparkSession, functions as F

from .schemas import ORDER_SCHEMA
from .spark_session import LAKE, get_spark

BRONZE = f"{LAKE}/bronze/orders_raw"
SILVER = f"{LAKE}/silver/orders_clean"
GOLD = f"{LAKE}/gold/kpi_city_10min"
RESTAURANTS = f"{LAKE}/bronze/reference/restaurants.json"
CHECKPOINTS = f"{LAKE}/checkpoints/jalon2"
WATERMARK = "10 minutes"
TRIGGER = "5 seconds"


def checkpoint(query_name: str) -> str:
    """Each query owns one stable checkpoint; never share it with another query."""
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", query_name):
        raise ValueError("query_name must contain only letters, digits, '_' or '-'")
    return f"{CHECKPOINTS}/{query_name}"


def get_streaming_spark(app_name: str) -> SparkSession:
    """Start in a fresh kernel: Delta extensions must precede session creation."""
    if SparkSession.getActiveSession() is not None:
        raise RuntimeError("Stop the existing SparkSession before starting Jalon 2")
    return get_spark(app_name, {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": "UTC",
    })


def read_orders(spark: SparkSession, *, topic: str = "orders",
                starting_offsets: str = "earliest"):
    """Raw Kafka rows. Existing checkpoint offsets supersede starting_offsets."""
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "true")
            .load())


def parse_orders(raw):
    """Typed payload plus Kafka provenance, without discarding malformed rows."""
    return (raw.select("topic", "partition", "offset",
                       F.col("value").cast("string").alias("raw_json"))
            .withColumn("order", F.from_json("raw_json", ORDER_SCHEMA))
            .select("topic", "partition", "offset", "raw_json", "order.*"))
