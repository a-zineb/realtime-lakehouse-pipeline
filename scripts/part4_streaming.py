"""Partie 4 - Structured Streaming depuis Kafka.

Four streaming queries run in parallel on the same Kafka source:
  1. raw_console     : parsed events -> console, outputMode append            (step 3)
  2. bronze_raw      : raw JSON + Kafka metadata -> lake/bronze/orders_raw/   (step 4)
  3. counts_console  : count by city x status -> console, outputMode complete (step 5)
  4. late_watch      : 10-min watermark on event_time (step 6)
       - windowed count by city (append: a window is emitted once the watermark passes its end)
       - foreachBatch that flags events older than the current watermark (= dropped by Spark)

Usage (inside the jupyter container, producer running in parallel):
    spark-submit scripts/part4_streaming.py --duration 150
"""
import argparse
import json
import time
from datetime import timedelta

from pyspark.sql import functions as F

from common import get_spark, KAFKA_BOOTSTRAP, TOPIC, LAKE, ORDERS_SCHEMA

parser = argparse.ArgumentParser()
parser.add_argument("--duration", type=int, default=150, help="seconds before stopping all queries")
parser.add_argument("--starting-offsets", default="latest")
parser.add_argument("--trigger", default="5 seconds", help="micro-batch interval")
args = parser.parse_args()

spark = get_spark("FastFood-Part4-Streaming")

# ---------------------------------------------------------------- source: Kafka (an unbounded table)
kafka = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("subscribe", TOPIC)
         .option("startingOffsets", args.starting_offsets)
         .load())
# Kafka columns: key, value (bytes), topic, partition, offset, timestamp, timestampType

# value (bytes) -> JSON string -> typed columns with the Part 3 schema
events = (kafka
          .select(F.col("partition"), F.col("offset"),
                  F.from_json(F.col("value").cast("string"), ORDERS_SCHEMA,
                              {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ssXXX"}).alias("e"))
          .select("partition", "offset", "e.*"))

TRIGGER = args.trigger   # micro-batch interval

# ---------------------------------------------------------------- 1) raw stream -> console (append)
q_raw = (events.select("partition", "offset", "order_id", "city", "status", "amount_mad",
                       "courier_id", "event_time")
         .writeStream.queryName("raw_console")
         .format("console").outputMode("append")
         .option("numRows", 8).option("truncate", False)
         .trigger(processingTime=TRIGGER)
         .start())

# ---------------------------------------------------------------- 2) raw JSON -> Bronze (file sink)
q_bronze = (kafka.select(F.col("key").cast("string").alias("key"),
                         F.col("value").cast("string").alias("value"),   # JSON exactly as read from Kafka
                         "topic", "partition", "offset",
                         F.col("timestamp").alias("kafka_timestamp"))
            .writeStream.queryName("bronze_raw")
            .format("json").outputMode("append")
            .option("path", f"{LAKE}/bronze/orders_raw/")
            .option("checkpointLocation", f"{LAKE}/checkpoints/part4_bronze_orders_raw/")
            .trigger(processingTime=TRIGGER)
            .start())

# ---------------------------------------------------------------- 3) count by city x status (complete)
q_counts = (events.groupBy("city", "status").count()
            .orderBy("city", "status")
            .writeStream.queryName("counts_console")
            .format("console").outputMode("complete")
            .option("numRows", 20).option("truncate", False)
            .trigger(processingTime=TRIGGER)
            .start())

# ---------------------------------------------------------------- 4) 10-minute watermark
WATERMARK_MIN = 10
windowed = (events
            .withWatermark("event_time", f"{WATERMARK_MIN} minutes")
            .groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
            .count()
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "city", "count"))
q_wm = (windowed.writeStream.queryName("windowed_wm")
        .format("console").outputMode("append")
        .option("numRows", 12).option("truncate", False)
        .trigger(processingTime=TRIGGER)
        .start())

# Explain the watermark with real events, applying the same rules as Spark:
#   watermark(N) = max(event_time) seen up to batch N-1 - 10 min   (used to close/evict windows)
#   late-event filter of batch N uses watermark(N-1)  (Spark >= 3.4, consistent across operators)
#   a late event is DROPPED only if its 10-min window is already closed for that filter
#   (window_end <= watermark(N-1)); otherwise it is ACCEPTED and still updates its window.
state = {"max_event_time": None, "wm_prev": None, "late": 0, "dropped": 0}


def window_end(ts):
    start = ts.replace(minute=ts.minute - ts.minute % 10, second=0, microsecond=0)
    return start + timedelta(minutes=10)


def flag_late(batch_df, batch_id):
    rows = batch_df.select("order_id", "status", "city", "event_time").collect()
    if not rows:
        return
    wm = None
    if state["max_event_time"] is not None:
        wm = state["max_event_time"] - timedelta(minutes=WATERMARK_MIN)
        late_filter = state["wm_prev"]          # Spark drops with the previous batch's watermark
        late = sorted((r for r in rows if r.event_time < wm), key=lambda r: r.event_time)
        for r in late:
            state["late"] += 1
            behind = (state["max_event_time"] - r.event_time).total_seconds() / 60
            w_end = window_end(r.event_time)
            if late_filter is not None and w_end <= late_filter:
                state["dropped"] += 1
                verdict = f"window ending {w_end:%H:%M} already closed -> DROPPED"
            else:
                verdict = f"window ending {w_end:%H:%M} still open -> accepted"
            print(f"[late_watch] batch {batch_id}: {r.order_id} {r.status:<9} {r.city:<10} "
                  f"event_time={r.event_time:%H:%M:%S}, watermark={wm:%H:%M:%S} "
                  f"({behind:.1f} min behind max event_time): {verdict}", flush=True)
    state["wm_prev"] = wm
    batch_max = max(r.event_time for r in rows)
    if state["max_event_time"] is None or batch_max > state["max_event_time"]:
        state["max_event_time"] = batch_max
    print(f"[late_watch] batch {batch_id}: {len(rows)} events | max event_time {state['max_event_time']:%H:%M:%S} "
          f"| watermark {'-' if wm is None else f'{wm:%H:%M:%S}'} | late so far {state['late']}, "
          f"dropped so far {state['dropped']}", flush=True)


q_late = (events.writeStream.queryName("late_watch")
          .foreachBatch(flag_late)
          .trigger(processingTime=TRIGGER)
          .start())

# ---------------------------------------------------------------- run, then stop cleanly
queries = [q_raw, q_bronze, q_counts, q_wm, q_late]
t0 = time.time()
while time.time() - t0 < args.duration:
    time.sleep(5)

print("\n================ progress summary ================", flush=True)
for q in queries:
    prog = q.recentProgress
    p = prog[-1] if prog else {}
    rows = sum(x.get("numInputRows", 0) for x in prog)
    dropped = sum(o.get("numRowsDroppedByWatermark", 0) for x in prog for o in (x.get("stateOperators") or []))
    print(f"{q.name:<15} batches={len(prog):>3} | input rows={rows:>5} "
          f"| watermark={p.get('eventTime', {}).get('watermark')} | droppedByWatermark={dropped}")
print("\nLast progress of windowed_wm (JSON):")
print(json.dumps(q_wm.lastProgress, indent=1)[:2500])
for q in queries:
    q.stop()
spark.stop()
