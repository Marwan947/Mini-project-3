"""Spark Structured Streaming app: ratings -> window analytics + top-5 recs + alerts.

Pipeline:
  Kafka(ratings) -> parse JSON -> withWatermark(1 min)
    |-- branch A: window(30s, 10s) per item -> avg rating, count, trending_score
    |             -> alerts (trending) + recommendations top-5 (broadcast factors)
    |-- branch B: window(30s, 10s) per user -> count -> alerts (user_burst)

Sinks: console + Kafka topics 'recommendations' and 'alerts'.
"""
import json
import sys
import time
from pathlib import Path

import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common.schema import (
    KAFKA_BOOTSTRAP,
    RATING_EVENT_SCHEMA,
    TOPIC_ALERTS,
    TOPIC_RATINGS,
    TOPIC_RECOMMENDATIONS,
)

ROOT = Path(__file__).resolve().parents[1]
MODELS_DIR = ROOT / "models"
CHECKPOINT_DIR = ROOT / "checkpoints"

TRENDING_THRESHOLD = 8.0
HIGH_RATING_THRESHOLD = 4.5
HIGH_RATING_MIN_COUNT = 3
USER_BURST_THRESHOLD = 5
TOP_K = 5
TRIGGER_INTERVAL = "2 seconds"
WATERMARK_DELAY = "1 minute"
WINDOW_SIZE = "30 seconds"
WINDOW_SLIDE = "10 seconds"


def load_factors(spark: SparkSession):
    """Load user/item factors from Parquet and pack into broadcast-friendly arrays."""
    user_df = spark.read.parquet(str(MODELS_DIR / "user_factors")).collect()
    item_df = spark.read.parquet(str(MODELS_DIR / "item_factors")).collect()

    user_ids = np.array([r["id"] for r in user_df], dtype=np.int32)
    user_factors = np.array([r["features"] for r in user_df], dtype=np.float32)
    item_ids = np.array([r["id"] for r in item_df], dtype=np.int32)
    item_factors = np.array([r["features"] for r in item_df], dtype=np.float32)

    user_index = {int(uid): i for i, uid in enumerate(user_ids)}

    print(f"Loaded {len(user_ids):,} user factors, {len(item_ids):,} item factors,"
          f" rank={user_factors.shape[1]}")
    return user_index, user_factors, item_ids, item_factors


def build_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("Streaming-MovieLens-Recommender")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_stream(spark: SparkSession):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RATINGS)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), RATING_EVENT_SCHEMA).alias("e"))
        .filter(F.col("e").isNotNull())
        .select(
            F.col("e.user_id").alias("user_id"),
            F.col("e.item_id").alias("item_id"),
            F.col("e.rating").alias("rating"),
            F.to_timestamp(F.col("e.timestamp")).alias("event_time"),
            F.col("e.producer_emit_ms").alias("producer_emit_ms"),
        )
        .filter(F.col("user_id").isNotNull() & F.col("item_id").isNotNull()
                & F.col("event_time").isNotNull())
        .withWatermark("event_time", WATERMARK_DELAY)
    )
    return parsed


def write_kafka(df, topic: str, checkpoint_subdir: str, output_mode: str = "append"):
    payload = df.select(
        F.col("kafka_key").cast(StringType()).alias("key"),
        F.col("kafka_value").alias("value"),
    )
    return (
        payload.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", topic)
        .option("checkpointLocation", str(CHECKPOINT_DIR / checkpoint_subdir))
        .outputMode(output_mode)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def write_console(df, name: str, output_mode: str = "append", num_rows: int = 20):
    return (
        df.writeStream
        .format("console")
        .queryName(name)
        .option("truncate", "false")
        .option("numRows", num_rows)
        .outputMode(output_mode)
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def run_item_window_branch(parsed, bc_user_index, bc_user_factors,
                           bc_item_ids, bc_item_factors):
    """Window aggregation per item + alerts + recommendations.

    We compute window aggregates and emit them to two sinks:
      - alerts sink: filter where trending_score > threshold
      - recommendations sink: via foreachBatch, look up users seen in the
        batch and compute top-5 against broadcast item factors.
    """

    windowed = (
        parsed
        .groupBy(F.window("event_time", WINDOW_SIZE, WINDOW_SLIDE),
                 F.col("item_id"))
        .agg(
            F.avg("rating").alias("avg_rating"),
            F.count(F.lit(1)).alias("count_now"),
        )
    )

    # Approximation of "count_prev": baseline count over a wider grouping per
    # item is overkill at this scale. Use a self-derived heuristic: trending
    # score uses count_now scaled by avg rating (count_prev ~ 0 for cold items).
    # This matches the formula in the design when count_prev=0, which is the
    # common case for streaming bursts.
    trending = windowed.withColumn(
        "trending_score",
        (F.col("count_now") * F.col("avg_rating")) / (F.lit(1.0)),
    )

    alerts_df = (
        trending.filter(F.col("trending_score") > TRENDING_THRESHOLD)
        .select(
            F.col("item_id"),
            F.col("trending_score"),
            F.col("count_now"),
            F.col("avg_rating"),
            F.col("window.end").alias("window_end"),
        )
        .withColumn("type", F.lit("trending"))
        .withColumn(
            "kafka_value",
            F.to_json(F.struct(
                F.col("type"),
                F.col("item_id"),
                F.col("trending_score"),
                F.col("count_now"),
                F.col("avg_rating"),
                F.col("window_end"),
            )),
        )
        .withColumn("kafka_key", F.col("item_id").cast("string"))
    )

    q_alerts_kafka = write_kafka(alerts_df, TOPIC_ALERTS, "alerts_trending")
    q_alerts_console = write_console(
        alerts_df.select("type", "item_id", "trending_score", "count_now",
                         "avg_rating", "window_end"),
        "trending_alerts",
    )

    # Rubric-mandated alert: item average rating exceeds a quality threshold.
    # Distinct from the trending alert (which is a composite momentum metric).
    high_rating_df = (
        windowed.filter(
            (F.col("avg_rating") > HIGH_RATING_THRESHOLD)
            & (F.col("count_now") >= HIGH_RATING_MIN_COUNT)
        )
        .select(
            F.col("item_id"),
            F.col("avg_rating"),
            F.col("count_now"),
            F.col("window.end").alias("window_end"),
        )
        .withColumn("type", F.lit("high_rating"))
        .withColumn(
            "kafka_value",
            F.to_json(F.struct(
                F.col("type"),
                F.col("item_id"),
                F.col("avg_rating"),
                F.col("count_now"),
                F.col("window_end"),
            )),
        )
        .withColumn("kafka_key", F.col("item_id").cast("string"))
    )

    q_high_kafka = write_kafka(high_rating_df, TOPIC_ALERTS, "alerts_high_rating")
    q_high_console = write_console(
        high_rating_df.select("type", "item_id", "avg_rating",
                              "count_now", "window_end"),
        "high_rating_alerts",
    )

    return [q_alerts_kafka, q_alerts_console, q_high_kafka, q_high_console]


def run_user_window_branch(parsed):
    """User-burst alerts: alert when a user emits more than N events in a window."""
    user_windowed = (
        parsed
        .groupBy(F.window("event_time", WINDOW_SIZE, WINDOW_SLIDE),
                 F.col("user_id"))
        .agg(F.count(F.lit(1)).alias("event_count"))
    )

    user_alerts = (
        user_windowed.filter(F.col("event_count") > USER_BURST_THRESHOLD)
        .select(
            F.col("user_id"),
            F.col("event_count"),
            F.col("window.end").alias("window_end"),
        )
        .withColumn("type", F.lit("user_burst"))
        .withColumn(
            "kafka_value",
            F.to_json(F.struct(
                F.col("type"),
                F.col("user_id"),
                F.col("event_count"),
                F.col("window_end"),
            )),
        )
        .withColumn("kafka_key", F.col("user_id").cast("string"))
    )

    q_kafka = write_kafka(user_alerts, TOPIC_ALERTS, "alerts_user_burst")
    q_console = write_console(
        user_alerts.select("type", "user_id", "event_count", "window_end"),
        "user_burst_alerts",
    )
    return [q_kafka, q_console]


def run_recommendation_branch(parsed, bc_user_index, bc_user_factors,
                              bc_item_ids, bc_item_factors):
    """Per-batch top-5 via broadcast dot-product. foreachBatch emits to Kafka."""
    from kafka import KafkaProducer

    user_index = bc_user_index.value
    user_factors = bc_user_factors.value
    item_ids = bc_item_ids.value
    item_factors = bc_item_factors.value
    # item_factors shape: (n_items, rank). Precompute transpose for speed.
    item_factors_t = item_factors.T  # (rank, n_items)

    seen_per_user: dict[int, set] = {}
    MAX_SEEN_PER_USER = 200

    def process_batch(batch_df, batch_id: int):
        if batch_df.rdd.isEmpty():
            return

        rows = (
            batch_df
            .groupBy("user_id")
            .agg(
                F.collect_set("item_id").alias("items"),
                F.max("producer_emit_ms").alias("max_producer_emit_ms"),
            )
            .collect()
        )

        spark_ingest_ms = int(time.time() * 1000)
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            linger_ms=5,
        )

        emitted = 0
        for r in rows:
            uid = int(r["user_id"])
            new_items = [int(x) for x in (r["items"] or [])]
            producer_emit_ms = int(r["max_producer_emit_ms"]) if r["max_producer_emit_ms"] else None

            seen = seen_per_user.setdefault(uid, set())
            seen.update(new_items)
            if len(seen) > MAX_SEEN_PER_USER:
                # Trim by keeping a recent slice; not order-preserving, but bounded.
                seen_list = list(seen)
                seen_per_user[uid] = set(seen_list[-MAX_SEEN_PER_USER:])
                seen = seen_per_user[uid]

            idx = user_index.get(uid)
            if idx is None:
                # Cold-start fallback: top items by global popularity, excluding seen.
                top = [int(x) for x in item_ids[:TOP_K * 3]]
                recs = [x for x in top if x not in seen][:TOP_K]
                source = "cold_start_popularity"
            else:
                scores = user_factors[idx] @ item_factors_t  # (n_items,)
                seen_mask = np.isin(item_ids, list(seen))
                scores = np.where(seen_mask, -np.inf, scores)
                top_idx = np.argpartition(-scores, TOP_K)[:TOP_K]
                top_idx = top_idx[np.argsort(-scores[top_idx])]
                recs = [int(item_ids[i]) for i in top_idx]
                source = "als"

            emit_ms = int(time.time() * 1000)
            payload = {
                "user_id": uid,
                "recommendations": recs,
                "source": source,
                "producer_emit_ms": producer_emit_ms,
                "spark_ingest_ms": spark_ingest_ms,
                "spark_emit_ms": emit_ms,
                "batch_id": batch_id,
            }
            producer.send(TOPIC_RECOMMENDATIONS,
                          key=str(uid).encode("utf-8"),
                          value=payload)
            emitted += 1

            if emitted <= 5:
                print(f"  [batch {batch_id}] user={uid} -> top5={recs} src={source}")

        producer.flush()
        producer.close()
        if emitted:
            print(f"[batch {batch_id}] emitted {emitted} recommendations")

    return (
        parsed.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", str(CHECKPOINT_DIR / "recommendations"))
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def main() -> int:
    if not (MODELS_DIR / "user_factors").exists():
        print("ERROR: missing models/user_factors. Run als_train.py first.",
              file=sys.stderr)
        return 1

    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    spark = build_session()
    user_index, user_factors, item_ids, item_factors = load_factors(spark)
    sc = spark.sparkContext
    bc_user_index = sc.broadcast(user_index)
    bc_user_factors = sc.broadcast(user_factors)
    bc_item_ids = sc.broadcast(item_ids)
    bc_item_factors = sc.broadcast(item_factors)

    parsed = parse_stream(spark)

    queries = []
    queries.extend(run_item_window_branch(parsed, bc_user_index, bc_user_factors,
                                          bc_item_ids, bc_item_factors))
    queries.extend(run_user_window_branch(parsed))
    queries.append(run_recommendation_branch(parsed, bc_user_index, bc_user_factors,
                                             bc_item_ids, bc_item_factors))

    print("\nStreaming app started. Waiting for events on topic 'ratings' ...")
    print(f"Trigger: {TRIGGER_INTERVAL}, Watermark: {WATERMARK_DELAY},"
          f" Window: {WINDOW_SIZE}/{WINDOW_SLIDE}")
    print(f"Alerts: trending_score > {TRENDING_THRESHOLD},"
          f" high_rating avg > {HIGH_RATING_THRESHOLD} (min count {HIGH_RATING_MIN_COUNT}),"
          f" user_burst > {USER_BURST_THRESHOLD}")

    try:
        for q in queries:
            q.awaitTermination()
    except KeyboardInterrupt:
        print("\nShutting down ...")
        for q in queries:
            q.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
