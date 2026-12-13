"""Partie 5 - Pipeline de production Spark-Kafka (Bronze -> Silver -> Gold).

Queries started on the same Kafka source:
  silver_orders_clean : watermark + dedup + stream-static join + distance_band
                        -> Parquet lake/silver/orders_clean/ (partitioned by city, event_date)
  gold_kpi_city_10min : tumbling 10-min window per city (orders, revenue)
                        -> Delta Lake lake/gold/kpi_city_10min/ (append)
  cancel_rate_sliding : sliding 10-min window every 5 min, cancellation rate -> console
  courier_sessions    : session window (5 min inactivity) per courier -> console (append:
                        a session is emitted once closed; update mode is not supported for session windows)

All sinks have a checkpoint under lake/checkpoints/part5_*: stopping and restarting this
script resumes exactly where it stopped (offsets of each micro-batch are in checkpoints/.../offsets).

Usage (inside the jupyter container):
    spark-submit scripts/part5_pipeline.py --duration 150
"""
import argparse
import time

from pyspark.sql import functions as F

from common import (get_spark, KAFKA_BOOTSTRAP, TOPIC, LAKE, ORDERS_SCHEMA,
                    RESTAURANTS_SCHEMA, RESTAURANTS_PATH)

parser = argparse.ArgumentParser()
parser.add_argument("--duration", type=int, default=150, help="seconds before stopping all queries")
parser.add_argument("--trigger", default="10 seconds")
args = parser.parse_args()

spark = get_spark("FastFood-Part5-Pipeline")
CKPT = f"{LAKE}/checkpoints"

# ---------------------------------------------------------------- source
# startingOffsets only applies to the FIRST start: after that, the checkpoint wins.
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "latest")
       .option("groupIdPrefix", "fastfood-part5")       # readable name in kafka-consumer-groups.sh
       .load())

events = (raw.select(F.col("partition").alias("kafka_partition"),
                     F.col("offset").alias("kafka_offset"),
                     F.from_json(F.col("value").cast("string"), ORDERS_SCHEMA,
                                 {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ssXXX"}).alias("e"))
          .select("kafka_partition", "kafka_offset", "e.*"))

# ---------------------------------------------------------------- 1) cleaning + dedup
# dropDuplicatesWithinWatermark (Spark 3.5) = dropDuplicates(["order_id", "status"]) whose state
# is purged by the watermark: without a watermark the dedup state would grow forever.
clean = (events
         .filter(F.col("order_id").isNotNull() & F.col("restaurant_id").isNotNull()
                 & F.col("city").isNotNull() & F.col("status").isNotNull()
                 & F.col("event_time").isNotNull())
         .withWatermark("event_time", "10 minutes")
         .dropDuplicatesWithinWatermark(["order_id", "status"]))

# ---------------------------------------------------------------- 2) enrichment (stream-static join)
restaurants = (spark.read.schema(RESTAURANTS_SCHEMA).json(RESTAURANTS_PATH)
               .select("restaurant_id", F.col("name").alias("restaurant_name"), "category"))

distance_band = (F.when(F.col("distance_km") < 2, "court")
                  .when(F.col("distance_km") <= 5, "moyen")
                  .when(F.col("distance_km") > 5, "long"))

enriched = (clean.join(F.broadcast(restaurants), "restaurant_id", "left")   # static side broadcast
            .withColumn("distance_band", distance_band)
            .withColumn("event_date", F.to_date("event_time")))

# ---------------------------------------------------------------- 3) Silver sink (Parquet)
q_silver = (enriched.writeStream.queryName("silver_orders_clean")
            .format("parquet").outputMode("append")
            .partitionBy("city", "event_date")
            .option("path", f"{LAKE}/silver/orders_clean/")
            .option("checkpointLocation", f"{CKPT}/part5_silver_orders_clean/")
            .trigger(processingTime=args.trigger)
            .start())

# ---------------------------------------------------------------- 4) windows
# a) tumbling 10 min: orders created + revenue of delivered orders, per city -> Gold (Delta)
kpi_10min = (clean
             .groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
             .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("orders"),
                  F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("delivered"),
                  F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                .otherwise(0.0)), 2).alias("revenue_mad"))
             .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                     "city", "orders", "delivered", "revenue_mad"))

q_gold = (kpi_10min.writeStream.queryName("gold_kpi_city_10min")
          .format("delta").outputMode("append")          # a window is written once, when closed
          .option("checkpointLocation", f"{CKPT}/part5_gold_kpi_city_10min/")
          .trigger(processingTime=args.trigger)
          .start(f"{LAKE}/gold/kpi_city_10min/"))

# b) sliding 10 min every 5 min: cancellation rate per city
cancel_rate = (clean
               .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
               .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("created"),
                    F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled"))
               .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                       "city", "created", "cancelled",
                       F.round(F.col("cancelled") / F.col("created"), 3).alias("cancel_rate")))

q_cancel = (cancel_rate.writeStream.queryName("cancel_rate_sliding")
            .format("console").outputMode("append")
            .option("numRows", 12).option("truncate", False)
            .option("checkpointLocation", f"{CKPT}/part5_cancel_rate_sliding/")
            .trigger(processingTime=args.trigger)
            .start())

# c) session window per courier: a session ends after 5 min without any event of that courier
sessions = (clean.filter(F.col("courier_id").isNotNull())
            .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id")
            .agg(F.count("*").alias("events"),
                 # countDistinct is not supported on streams; after dedup there is exactly one
                 # DELIVERED event per delivered order, so this counts the deliveries of the session
                 F.sum(F.when(F.col("status") == "DELIVERED", 1).otherwise(0)).alias("deliveries"))
            .select("courier_id", F.col("s.start").alias("session_start"),
                    F.col("s.end").alias("session_end"),
                    F.round((F.col("s.end").cast("long") - F.col("s.start").cast("long")) / 60, 1)
                     .alias("duration_min"),
                    "events", "deliveries"))

q_sessions = (sessions.writeStream.queryName("courier_sessions")
              .format("console").outputMode("append")
              .option("numRows", 8).option("truncate", False)
              .option("checkpointLocation", f"{CKPT}/part5_courier_sessions/")
              .trigger(processingTime=args.trigger)
              .start())

# ---------------------------------------------------------------- run, then stop cleanly
queries = [q_silver, q_gold, q_cancel, q_sessions]
t0 = time.time()
while time.time() - t0 < args.duration:
    time.sleep(5)
    for q in queries:
        if q.exception():
            raise RuntimeError(f"{q.name} failed: {q.exception()}")

print("\n================ progress summary ================", flush=True)
for q in queries:
    prog = q.recentProgress
    p = prog[-1] if prog else {}
    rows = sum(x.get("numInputRows", 0) for x in prog)
    dropped = sum(o.get("numRowsDroppedByWatermark", 0) for x in prog for o in (x.get("stateOperators") or []))
    print(f"{q.name:<20} batches={len(prog):>3} | input rows={rows:>5} "
          f"| last batchId={p.get('batchId')} | watermark={p.get('eventTime', {}).get('watermark')} "
          f"| droppedByWatermark={dropped} | end offsets={p.get('sources', [{}])[0].get('endOffset')}",
          flush=True)
for q in queries:
    q.stop()
spark.stop()
