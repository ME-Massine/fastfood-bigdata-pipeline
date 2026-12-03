"""SparkSession factory shared by every notebook.

The notebook kernel (container "jupyter") is the Spark *driver*; it connects to
the standalone cluster manager (spark-master) which starts *executors* on the
two workers. Cluster-wide settings (S3A endpoint, executor sizing) live in
docker/spark/spark-defaults.conf; only the secrets are injected here.
"""
import os
import time

from pyspark.sql import SparkSession

SPARK_MASTER = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
LAKE = "s3a://lake"


def get_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK_MASTER)
        # executors must be able to call the driver back: use the container hostname
        .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "jupyter"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"))
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    wait_for_executors(spark)
    return spark


def wait_for_executors(spark: SparkSession, expected: int = 2, timeout_s: int = 60) -> int:
    """Block until `expected` executors are registered (one per worker).

    Executors start asynchronously after the SparkSession is created; until they
    register, sc.defaultParallelism falls back to 2 and the first jobs run on a
    partial cluster.
    """
    tracker = spark.sparkContext._jsc.sc().statusTracker()
    deadline = time.time() + timeout_s
    while True:
        n = len(tracker.getExecutorInfos()) - 1  # the list also contains the driver
        if n >= expected or time.time() > deadline:
            return n
        time.sleep(0.5)


def show_cluster_info(spark: SparkSession) -> None:
    sc = spark.sparkContext
    print(f"Spark version        : {spark.version}")
    print(f"Master               : {sc.master}")
    print(f"App name             : {sc.appName}")
    print(f"Application id       : {sc.applicationId}")
    print(f"defaultParallelism   : {sc.defaultParallelism}")
    print(f"Driver UI            : http://localhost:{sc.uiWebUrl.rsplit(':', 1)[-1]}")
