"""Partie 5 - checks after the stop / restart test.

  --stage before : counts after the first run (before restart)
  --stage after  : counts after the restart + full reconciliation with Kafka + Gold Delta table

Reconciliation (no loss, no duplicate): every Kafka message in the offset range processed by the
Silver query must be either
  (a) in Silver (matched on kafka_partition + kafka_offset), or
  (b) a duplicate of an (order_id, status) already in Silver (removed by dedup), or
  (c) a late event dropped by the watermark.
and no (kafka_partition, kafka_offset) may appear twice in Silver.
"""
import argparse
import json

from pyspark.sql import functions as F

from common import get_spark, KAFKA_BOOTSTRAP, TOPIC, LAKE, ORDERS_SCHEMA

parser = argparse.ArgumentParser()
parser.add_argument("--stage", choices=["before", "after"], required=True)
args = parser.parse_args()

spark = get_spark("FastFood-Part5-Checks")
SILVER = f"{LAKE}/silver/orders_clean/"
GOLD = f"{LAKE}/gold/kpi_city_10min/"
CKPT = f"{LAKE}/checkpoints/part5_silver_orders_clean"


def read_json_lines(path):
    """Checkpoint files are small text files: version line, metadata line(s), offsets JSON."""
    return [r.value for r in spark.read.text(path).collect()]


# ---------------------------------------------------------------- checkpoint offsets
fs_path = spark._jvm.org.apache.hadoop.fs.Path(f"{CKPT}/offsets")
fs = fs_path.getFileSystem(spark._jsc.hadoopConfiguration())
batch_ids = sorted(int(s.getPath().getName()) for s in fs.listStatus(fs_path)
                   if s.getPath().getName().isdigit())
last = batch_ids[-1]
start_offsets = json.loads(read_json_lines(f"{CKPT}/sources/0/0")[-1])[TOPIC]
end_offsets = json.loads(read_json_lines(f"{CKPT}/offsets/{last}")[-1])[TOPIC]
print(f"checkpoint {CKPT}/offsets : {len(batch_ids)} batch files (0..{last})")
print(f"  first start offsets (sources/0/0) : {start_offsets}")
print(f"  end offsets of last batch {last:<5}  : {end_offsets}")

# ---------------------------------------------------------------- Silver counts
silver = spark.read.parquet(SILVER)
n_silver = silver.count()
n_keys = silver.select("kafka_partition", "kafka_offset").distinct().count()
n_dup_keys = silver.groupBy("order_id", "status").count().filter("count > 1").count()
print(f"\n[{args.stage}] Silver rows: {n_silver} | distinct (partition, offset): {n_keys} "
      f"| (order_id, status) present twice: {n_dup_keys}")
silver.groupBy("city").count().orderBy("city").show()

if args.stage == "after":
    # ------------------------------------------------------------ reconciliation with Kafka
    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
             .option("subscribe", TOPIC)
             .option("startingOffsets", json.dumps({TOPIC: start_offsets}))
             .option("endingOffsets", json.dumps({TOPIC: end_offsets}))
             .load()
             .select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                     F.from_json(F.col("value").cast("string"), ORDERS_SCHEMA,
                                 {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ssXXX"}).alias("e"))
             .select("kafka_partition", "kafka_offset", "e.order_id", "e.status"))
    n_kafka = kafka.count()
    in_silver = kafka.join(silver.select("kafka_partition", "kafka_offset"),
                           ["kafka_partition", "kafka_offset"], "left_semi")
    not_in_silver = kafka.join(silver.select("kafka_partition", "kafka_offset"),
                               ["kafka_partition", "kafka_offset"], "left_anti")
    dup_removed = not_in_silver.join(silver.select("order_id", "status").distinct(),
                                     ["order_id", "status"], "left_semi")
    other = not_in_silver.join(silver.select("order_id", "status").distinct(),
                               ["order_id", "status"], "left_anti")
    print("Reconciliation Kafka -> Silver over the processed offset range")
    print(f"  Kafka messages in range                  : {n_kafka}")
    print(f"  (a) written to Silver                    : {in_silver.count()}")
    print(f"  (b) duplicates removed by dedup          : {dup_removed.count()}")
    print(f"  (c) not in Silver, not a duplicate (late): {other.count()}")
    other.show(10, truncate=False)

    # ------------------------------------------------------------ Gold Delta table
    gold = spark.read.format("delta").load(GOLD)
    n_gold = gold.count()
    n_gold_keys = gold.select("window_start", "city").distinct().count()
    print(f"Gold kpi_city_10min: {n_gold} rows | distinct (window_start, city): {n_gold_keys}")
    gold.orderBy("window_start", "city").show(40, truncate=False)
    print("DESCRIBE HISTORY (Delta transaction log):")
    (spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`")
     .select("version", "timestamp", "operation",
             F.col("operationParameters.outputMode").alias("outputMode"),
             F.col("operationParameters.epochId").alias("epochId"),
             F.col("operationMetrics.numOutputRows").alias("numOutputRows"))
     .show(60, truncate=False))
spark.stop()
