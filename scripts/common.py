"""Shared SparkSession factory for the Milestone 2 jobs (Parts 4, 5, 6).

Same cluster / MinIO settings as the Milestone 1 notebooks, plus Delta Lake.
All jars (Kafka source, Delta, GraphFrames) are already in the image ($SPARK_HOME/jars).
"""
from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, IntegerType, TimestampType)

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "orders"
LAKE = "s3a://lake"
RESTAURANTS_PATH = "file:///workspace/data/restaurants.json"   # mounted on driver AND workers

# Same schema as Part 3 (event_time is ISO-8601 UTC, e.g. 2026-11-15T12:34:56Z)
ORDERS_SCHEMA = StructType([
    StructField("order_id",      StringType(),    True),
    StructField("restaurant_id", StringType(),    True),
    StructField("customer_id",   StringType(),    True),
    StructField("city",          StringType(),    True),
    StructField("status",        StringType(),    True),
    StructField("amount_mad",    DoubleType(),    True),
    StructField("items_count",   IntegerType(),   True),
    StructField("distance_km",   DoubleType(),    True),
    StructField("courier_id",    StringType(),    True),
    StructField("event_time",    TimestampType(), True),
])

RESTAURANTS_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name",          StringType(), True),
    StructField("city",          StringType(), True),
    StructField("category",      StringType(), True),
    StructField("latitude",      DoubleType(), True),
    StructField("longitude",     DoubleType(), True),
])


def get_spark(app_name, shuffle_partitions=4):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", "768m")
        .config("spark.cores.max", "4")
        .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
        # Small data: few partitions after a shuffle; also = number of state stores in streaming
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        # --- S3A -> MinIO (local lab credentials, same as the README)
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # --- Delta Lake (Part 5, Gold layer)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
