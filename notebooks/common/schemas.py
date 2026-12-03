"""Explicit schemas (no inference) for the orders events and the restaurants.

Defined once here and reused in Part 3 (batch) and Part 5 (from_json on the
Kafka stream).
"""
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("restaurant_id", StringType(), nullable=True),
    StructField("customer_id", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("status", StringType(), nullable=True),
    StructField("amount_mad", DoubleType(), nullable=True),
    StructField("items_count", IntegerType(), nullable=True),
    StructField("distance_km", DoubleType(), nullable=True),
    StructField("courier_id", StringType(), nullable=True),
    StructField("event_time", TimestampType(), nullable=True),  # ISO-8601, e.g. 2026-11-15T12:34:56Z
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), nullable=False),
    StructField("name", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("latitude", DoubleType(), nullable=True),
    StructField("longitude", DoubleType(), nullable=True),
])
