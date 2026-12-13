"""Smoke test of the Milestone 2 dependencies: Kafka source, Delta Lake, GraphFrames."""
from common import get_spark, KAFKA_BOOTSTRAP, TOPIC, LAKE

spark = get_spark("FastFood-check-deps")
print("Spark", spark.version, "| parallelism:", spark.sparkContext.defaultParallelism)

# 1) Kafka source (batch read of the topic; empty topic is fine)
kdf = (spark.read.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest").option("endingOffsets", "latest")
       .load())
print("[kafka] OK, messages currently in topic:", kdf.count())

# 2) Delta Lake on MinIO
path = f"{LAKE}/tmp/delta_smoke"
spark.range(5).write.format("delta").mode("overwrite").save(path)
print("[delta] OK, rows read back:", spark.read.format("delta").load(path).count())

# 3) GraphFrames (Python module comes from the jar on PYTHONPATH)
from graphframes import GraphFrame
v = spark.createDataFrame([("a",), ("b",), ("c",)], ["id"])
e = spark.createDataFrame([("a", "b"), ("b", "c")], ["src", "dst"])
print("[graphframes] OK, degrees:", sorted(GraphFrame(v, e).degrees.collect()))
spark.stop()
