"""Consume the 'recommendations' topic and report p50/p95/p99 latency.

Latency = spark_emit_ms - producer_emit_ms (end-to-end from event publish to
recommendation emit). Run while producer + streaming_app are both active.
"""
import argparse
import json
import statistics
import sys
import time

from kafka import KafkaConsumer

from common.schema import KAFKA_BOOTSTRAP, TOPIC_RECOMMENDATIONS


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=60.0,
                    help="Seconds to collect samples")
    ap.add_argument("--min-samples", type=int, default=20)
    args = ap.parse_args()

    consumer = KafkaConsumer(
        TOPIC_RECOMMENDATIONS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        consumer_timeout_ms=2000,
        group_id=f"latency-monitor-{int(time.time())}",
    )

    print(f"Collecting samples for {args.duration:.0f}s "
          f"(min {args.min_samples}) ...")
    deadline = time.time() + args.duration
    samples_ms: list[float] = []
    cold = 0

    while time.time() < deadline:
        for msg in consumer:
            payload = msg.value
            prod = payload.get("producer_emit_ms")
            emit = payload.get("spark_emit_ms")
            if prod is None or emit is None:
                continue
            samples_ms.append(emit - prod)
            if payload.get("source") == "cold_start_popularity":
                cold += 1
            if time.time() >= deadline:
                break

    consumer.close()

    n = len(samples_ms)
    if n < args.min_samples:
        print(f"WARN: only {n} samples (need {args.min_samples}). "
              "Producer/streaming app may not be running.", file=sys.stderr)
        if n == 0:
            return 1

    samples_ms.sort()
    p50 = samples_ms[int(n * 0.50)] if n else 0
    p95 = samples_ms[int(n * 0.95)] if n else 0
    p99 = samples_ms[min(int(n * 0.99), n - 1)] if n else 0

    print("\n=== Recommendation Latency ===")
    print(f"  samples : {n}")
    print(f"  cold    : {cold}")
    print(f"  mean    : {statistics.mean(samples_ms):.1f} ms")
    print(f"  p50     : {p50:.1f} ms")
    print(f"  p95     : {p95:.1f} ms")
    print(f"  p99     : {p99:.1f} ms")
    print(f"  max     : {samples_ms[-1]:.1f} ms")
    print(f"\n  target  : p95 < 5000 ms  --> "
          f"{'PASS' if p95 < 5000 else 'FAIL'}")
    return 0 if (n and p95 < 5000) else 1


if __name__ == "__main__":
    sys.exit(main())
