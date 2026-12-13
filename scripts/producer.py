"""FastFood.ma order event generator.

Each order produces a sequence of state-change events (one JSON object each):
    CREATED -> PICKED_UP -> DELIVERED
    CREATED -> CANCELLED                 (cancelled before pickup: no courier yet)
    CREATED -> PICKED_UP -> CANCELLED    (cancelled after pickup)

Two times per event:
    event_time    : when it happened (stored in the JSON)
    emission time : when it is written / sent (decides the order of the output)

Realistic defects required by the project:
    ~5% late events : emitted 1 to 15 min after their event_time (courier offline)
    ~2% duplicates  : same event (same order_id + status) emitted twice (retry)

Modes:
    --mode file  : write a history file (JSON Lines), events in emission order
    --mode kafka : publish events to the Kafka topic `orders` in (accelerated) real time

Kafka mode uses a SIMULATED CLOCK running --speed times faster than real time
(default 60: 1 real second = 1 minute of event_time). An order lasts 20-40 minutes,
so without acceleration a 10-minute window would take 10 real minutes to close.
Spark's watermark only follows event_time, so the semantics are unchanged.
Late events are held back 1-15 simulated minutes; duplicates are re-sent.

Deterministic (file mode): same --seed / --end / --days -> same output.
File mode: standard library only. Kafka mode: needs kafka-python (in the image).

Usage (inside the jupyter container, from /workspace):
    python scripts/producer.py --mode file --n 50000 --out data/orders_history.jsonl
    python scripts/producer.py --mode kafka --rate 20 --duration 300
"""
import argparse
import heapq
import json
import random
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

# ----------------------------------------------------------------- business parameters
CITY_WEIGHTS = {"Casablanca": 0.45, "Rabat": 0.20, "Marrakech": 0.20, "Tanger": 0.15}
CITY_CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TNG"}
COURIERS_PER_CITY = {"Casablanca": 25, "Rabat": 15, "Marrakech": 15, "Tanger": 10}
CUSTOMERS_PER_CITY = {"Casablanca": 8000, "Rabat": 4000, "Marrakech": 4000, "Tanger": 2500}
CANCEL_RATE = {"Casablanca": 0.10, "Rabat": 0.07, "Marrakech": 0.09, "Tanger": 0.06}
TRAFFIC_FACTOR = {"Casablanca": 1.30, "Rabat": 1.10, "Marrakech": 1.15, "Tanger": 1.00}
ITEM_PRICE_MAD = {"pizza": 55, "tacos": 40, "sushi": 85, "marocain": 60,
                  "burger": 45, "poulet": 50, "healthy": 65}

# Orders per hour of day (0h..23h): lunch and dinner peaks
HOUR_WEIGHTS = [1, 1, 1, 1, 1, 1, 2, 3, 4, 4, 5, 8,
                14, 14, 8, 5, 4, 5, 8, 13, 14, 11, 6, 3]
PEAK_HOURS = {12, 13, 19, 20, 21}
PEAK_SLOWDOWN = 1.25

# ----------------------------------------------------------------- defects
LATE_RATE = 0.05
LATE_MIN_S, LATE_MAX_S = 60, 15 * 60
NORMAL_MAX_DELAY_S = 3
DUP_RATE = 0.02
DUP_MAX_GAP_S = 30


# ================================================================= reference data
def load_restaurants(path):
    """restaurants.json (JSON Lines) -> {city: [restaurant, ...]}"""
    by_city = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            by_city.setdefault(r["city"], []).append(r)
    return by_city


def build_pools(rng, restaurants_by_city):
    """Per city: restaurants with popularity weights, customer ids, courier ids."""
    pools = {}
    next_customer = 1
    for city in CITY_WEIGHTS:
        restaurants = restaurants_by_city[city]
        # Zipf-like popularity: a few restaurants receive many orders
        weights = [1 / rank ** 0.8 for rank in range(1, len(restaurants) + 1)]
        rng.shuffle(weights)
        n_customers = CUSTOMERS_PER_CITY[city]
        pools[city] = {
            "restaurants": restaurants,
            "weights": weights,
            "customers": [f"C-{i:05d}" for i in range(next_customer, next_customer + n_customers)],
            "couriers": [f"L-{CITY_CODES[city]}-{i:02d}" for i in range(1, COURIERS_PER_CITY[city] + 1)],
        }
        next_customer += n_customers
    return pools


# ================================================================= one order
def order_events(rng, order_num, created_at, city, pool):
    """All events of one order, in true chronological order (event_time = datetime)."""
    restaurant = rng.choices(pool["restaurants"], weights=pool["weights"])[0]
    items = rng.randint(1, 6)
    distance = round(min(12.0, 0.3 + rng.gammavariate(2.0, 1.6)), 1)
    unit_price = ITEM_PRICE_MAD[restaurant["category"]]
    amount = sum(unit_price * rng.uniform(0.8, 1.3) for _ in range(items)) + 10 + 1.5 * distance

    base = {
        "order_id": f"ORD-{order_num:07d}",
        "restaurant_id": restaurant["restaurant_id"],
        "customer_id": rng.choice(pool["customers"]),
        "city": city,
        "status": None,
        "amount_mad": round(amount, 2),
        "items_count": items,
        "distance_km": distance,
        "courier_id": None,
        "event_time": None,
    }
    courier = rng.choice(pool["couriers"])
    slowdown = TRAFFIC_FACTOR[city] * (PEAK_SLOWDOWN if created_at.hour in PEAK_HOURS else 1.0)

    def event(status, when, has_courier):
        return dict(base, status=status, event_time=when,
                    courier_id=courier if has_courier else None)

    events = [event("CREATED", created_at, False)]
    pickup_at = created_at + timedelta(minutes=rng.uniform(8, 25) * slowdown)

    if rng.random() < CANCEL_RATE[city]:
        if rng.random() < 0.8:                       # before pickup: no courier yet
            cancel_at = created_at + timedelta(minutes=rng.uniform(1, 10))
            events.append(event("CANCELLED", cancel_at, False))
        else:                                        # after pickup
            events.append(event("PICKED_UP", pickup_at, True))
            cancel_at = pickup_at + timedelta(minutes=rng.uniform(2, 10))
            events.append(event("CANCELLED", cancel_at, True))
        return events

    travel_min = (distance * rng.uniform(2.5, 4.0) + rng.uniform(2, 6)) * slowdown
    events.append(event("PICKED_UP", pickup_at, True))
    events.append(event("DELIVERED", pickup_at + timedelta(minutes=travel_min), True))
    return events


# ================================================================= defects
def emissions(rng, event):
    """When is this event written? -> [(emission_time, event)], 1 or 2 copies."""
    happened = event["event_time"]
    if rng.random() < LATE_RATE:                     # courier offline -> arrives late
        delay = rng.uniform(LATE_MIN_S, LATE_MAX_S)
    else:                                            # normal network delay
        delay = rng.uniform(0, NORMAL_MAX_DELAY_S)
    emitted_at = happened + timedelta(seconds=delay)
    copies = [(emitted_at, event)]
    if rng.random() < DUP_RATE:                      # retry -> duplicate
        copies.append((emitted_at + timedelta(seconds=rng.uniform(1, DUP_MAX_GAP_S)), event))
    return copies


# ================================================================= file mode
def random_created_at(rng, start, days):
    day = rng.randrange(days)
    hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
    return start + timedelta(days=day, hours=hour, seconds=rng.uniform(0, 3600))


def to_json(event):
    return json.dumps(dict(event, event_time=event["event_time"].strftime("%Y-%m-%dT%H:%M:%SZ")),
                      ensure_ascii=False)


def run_file_mode(args, rng, pools):
    end = datetime.fromisoformat(args.end).replace(tzinfo=timezone.utc)
    start = end - timedelta(days=args.days)
    cities, city_weights = list(CITY_WEIGHTS), list(CITY_WEIGHTS.values())

    emitted, order_num = [], 0
    while len(emitted) < args.n:
        order_num += 1
        city = rng.choices(cities, weights=city_weights)[0]
        created_at = random_created_at(rng, start, args.days)
        for ev in order_events(rng, order_num, created_at, city, pools[city]):
            emitted.extend(emissions(rng, ev))

    # Output order = emission order (late events land among later ones)
    emitted.sort(key=lambda pair: pair[0])
    emitted = emitted[:args.n]

    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        for _, ev in emitted:
            f.write(to_json(ev) + "\n")

    # ---- summary (computed on what was actually written)
    late = sum(1 for t, ev in emitted if (t - ev["event_time"]).total_seconds() >= LATE_MIN_S)
    keys = Counter((ev["order_id"], ev["status"]) for _, ev in emitted)
    duplicates = sum(c - 1 for c in keys.values())
    print(f"Wrote {len(emitted)} events ({len({k[0] for k in keys})} orders) to {args.out}")
    print(f"  window     : {start:%Y-%m-%d} -> {end:%Y-%m-%d}")
    print(f"  by status  : {dict(Counter(ev['status'] for _, ev in emitted))}")
    print(f"  by city    : {dict(Counter(ev['city'] for _, ev in emitted))}")
    print(f"  late (>=1m): {late} ({late / len(emitted):.1%})")
    print(f"  duplicates : {duplicates} ({duplicates / len(emitted):.1%})")


# ================================================================= kafka mode
EVENTS_PER_ORDER = 2.9     # average (CREATED + PICKED_UP + DELIVERED, fewer when cancelled)


def run_kafka_mode(args, rng, pools):
    from kafka import KafkaProducer   # imported here: file mode keeps working without it

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",                    # wait for the broker to persist each message
        linger_ms=20,                  # small batching
    )
    cities, city_weights = list(CITY_WEIGHTS), list(CITY_WEIGHTS.values())
    order_rate = args.rate / EVENTS_PER_ORDER          # new orders per real second

    # Simulated clock: starts "now" (UTC), runs args.speed times faster than real time
    sim_start = datetime.now(timezone.utc).replace(microsecond=0)
    real_start = last_log = time.monotonic()
    pending = []          # heap of (emission_sim_time, seq, event): events waiting to be sent
    seq = order_num = sent = late = dups = 0
    to_create = 0.0
    stats = Counter()

    print(f"Kafka mode: {args.rate} events/s -> topic '{args.topic}' on {args.bootstrap}, "
          f"speed x{args.speed}, duration {args.duration or 'unlimited'} s")
    try:
        while not args.duration or time.monotonic() - real_start < args.duration:
            tick = time.monotonic()
            sim_now = sim_start + timedelta(seconds=(tick - real_start) * args.speed)

            # 1) create new orders at the requested rate (fractional accumulator)
            to_create += order_rate * 0.1
            while to_create >= 1:
                to_create -= 1
                order_num += 1
                city = rng.choices(cities, weights=city_weights)[0]
                for ev in order_events(rng, order_num, sim_now, city, pools[city]):
                    copies = emissions(rng, ev)
                    for i, (emit_at, e) in enumerate(copies):
                        # late = held back by more than the normal network delay
                        if (emit_at - e["event_time"]).total_seconds() >= LATE_MIN_S:
                            late += 1 if i == 0 else 0
                        dups += 1 if i == 1 else 0
                        seq += 1
                        heapq.heappush(pending, (emit_at, seq, e))

            # 2) send every event whose emission time has been reached
            while pending and pending[0][0] <= sim_now:
                _, _, ev = heapq.heappop(pending)
                producer.send(args.topic, key=ev["order_id"].encode(), value=to_json(ev).encode())
                sent += 1
                stats[ev["status"]] += 1

            if tick - last_log >= 10:                  # progress line every 10 real seconds
                last_log = tick
                print(f"  sim {sim_now:%H:%M} | sent {sent} | by status {dict(stats)}", flush=True)
            time.sleep(max(0.0, 0.1 - (time.monotonic() - tick)))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
    print(f"Sent {sent} events ({order_num} orders created), late {late}, duplicates {dups}, "
          f"still pending (future events not sent) {len(pending)}")


# ================================================================= main
def main():
    parser = argparse.ArgumentParser(description="FastFood.ma order event generator")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True,
                        help="file = JSON Lines history ; kafka = live stream to Kafka")
    parser.add_argument("--rate", type=float, default=20, help="kafka: events per real second")
    parser.add_argument("--speed", type=float, default=60,
                        help="kafka: simulated clock speed-up (60 = 1 s real -> 1 min event_time)")
    parser.add_argument("--duration", type=float, default=0, help="kafka: seconds to run (0 = until Ctrl+C)")
    parser.add_argument("--bootstrap", default="kafka:9092", help="kafka: bootstrap servers")
    parser.add_argument("--topic", default="orders", help="kafka: topic")
    parser.add_argument("--n", type=int, default=50000, help="number of events (lines)")
    parser.add_argument("--out", default="data/orders_history.jsonl")
    parser.add_argument("--restaurants", default="data/restaurants.json")
    parser.add_argument("--end", default="2026-11-30", help="end of the history window (UTC date)")
    parser.add_argument("--days", type=int, default=30, help="length of the history window")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    pools = build_pools(rng, load_restaurants(args.restaurants))
    if args.mode == "file":
        run_file_mode(args, rng, pools)
    else:
        run_kafka_mode(args, rng, pools)


if __name__ == "__main__":
    main()
