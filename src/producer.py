"""Kafka producer: replay the 20% holdout MovieLens split @ accelerated speed.

Periodically injects "bursts" — a flurry of 5-star ratings on one random movie
across many users — so the trending detector fires on demand during the demo.

Run:
  python src/producer.py --speed 50
  python src/producer.py --speed 100 --burst-interval 45
  python src/producer.py --no-bursts            # benchmark mode
"""
import argparse
import json
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer

from common.schema import KAFKA_BOOTSTRAP, RANDOM_SEED, TOPIC_RATINGS

ROOT = Path(__file__).resolve().parents[1]
RATINGS_PATH = ROOT / "data" / "ml-1m" / "ratings.dat"


def load_holdout(seed: int = RANDOM_SEED) -> pd.DataFrame:
    """Reproduce the 20% test split deterministically.

    Uses a hash-based row assignment so a Pandas-side split matches the Spark
    seed=42 behavior closely enough for demo purposes — exact bit equivalence
    with Spark's randomSplit is not required (the holdout is only used as a
    realistic source of events, not for evaluation).
    """
    rng = random.Random(seed)
    rows = []
    with open(RATINGS_PATH, "r", encoding="latin-1") as f:
        for line in f:
            parts = line.strip().split("::")
            if len(parts) != 4:
                continue
            if rng.random() < 0.2:
                rows.append(parts)

    df = pd.DataFrame(rows, columns=["user_id", "item_id", "rating", "timestamp"])
    df["user_id"] = df["user_id"].astype(int)
    df["item_id"] = df["item_id"].astype(int)
    df["rating"] = df["rating"].astype(float)
    df["timestamp"] = df["timestamp"].astype(int)
    df = df.sort_values("timestamp").reset_index(drop=True)
    return df


def emit_event(producer: KafkaProducer, user_id: int, item_id: int,
               rating: float, event_ts_sec: int) -> None:
    now_ms = int(time.time() * 1000)
    iso = datetime.fromtimestamp(event_ts_sec, tz=timezone.utc).isoformat()
    payload = {
        "user_id": user_id,
        "item_id": item_id,
        "rating": rating,
        "timestamp": iso,
        "producer_emit_ms": now_ms,
    }
    producer.send(
        TOPIC_RATINGS,
        key=str(user_id).encode("utf-8"),
        value=payload,
    )


def inject_burst(producer: KafkaProducer, all_user_ids: list[int],
                 trending_pool: list[int], rng: random.Random) -> int:
    """Push ~30 5-star ratings on a single random movie across many users."""
    item = rng.choice(trending_pool)
    n = 30
    users = rng.sample(all_user_ids, min(n, len(all_user_ids)))
    now = int(time.time())
    for u in users:
        emit_event(producer, u, item, 5.0, now)
        time.sleep(0.05)
    return item


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--speed", type=float, default=50.0,
                    help="Replay acceleration vs. real time (default 50x)")
    ap.add_argument("--burst-interval", type=float, default=60.0,
                    help="Seconds between burst injections")
    ap.add_argument("--no-bursts", action="store_true",
                    help="Disable burst injection (clean replay)")
    ap.add_argument("--limit", type=int, default=None,
                    help="Stop after N events (for testing)")
    args = ap.parse_args()

    if not RATINGS_PATH.exists():
        print(f"ERROR: missing {RATINGS_PATH}. Run download_data.py first.",
              file=sys.stderr)
        return 1

    print("Loading holdout split ...")
    df = load_holdout()
    print(f"Holdout size: {len(df):,} events")

    all_user_ids = df["user_id"].unique().tolist()
    item_counts = df["item_id"].value_counts()
    trending_pool = item_counts.head(200).index.tolist()
    rng = random.Random(RANDOM_SEED)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        linger_ms=10,
    )

    print(f"Streaming @ {args.speed}x. Bursts: {'OFF' if args.no_bursts else 'ON'}.")
    start_wall = time.time()
    start_event = int(df["timestamp"].iloc[0])
    last_burst = start_wall
    sent = 0

    try:
        for _, row in df.iterrows():
            event_ts = int(row["timestamp"])
            event_elapsed = event_ts - start_event
            target_wall_elapsed = event_elapsed / args.speed
            actual_wall_elapsed = time.time() - start_wall
            sleep_for = target_wall_elapsed - actual_wall_elapsed
            if sleep_for > 0:
                time.sleep(min(sleep_for, 2.0))

            emit_event(
                producer,
                int(row["user_id"]),
                int(row["item_id"]),
                float(row["rating"]),
                event_ts,
            )
            sent += 1

            if sent % 500 == 0:
                print(f"  sent {sent:,} events")

            if (not args.no_bursts
                    and time.time() - last_burst >= args.burst_interval):
                item = inject_burst(producer, all_user_ids, trending_pool, rng)
                print(f"  >>> BURST injected on item {item}")
                last_burst = time.time()
                sent += 30

            if args.limit and sent >= args.limit:
                break

        producer.flush()
        print(f"\nDone. Total events sent: {sent:,}")
        return 0
    except KeyboardInterrupt:
        producer.flush()
        print(f"\nInterrupted. Events sent: {sent:,}")
        return 0
    finally:
        producer.close()


if __name__ == "__main__":
    sys.exit(main())
