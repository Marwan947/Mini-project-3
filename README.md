# Real-Time Movie Recommendation System

End-to-end system combining batch ALS (PySpark MLlib) with real-time Kafka + Spark Structured Streaming. Built for Big Data Analytics Mini Project 3.

**Domain:** Movies (MovieLens 1M).
**Focus:** Real-Time Intelligence (trending detection + burst alerts).
**Latency target:** < 5s end-to-end (bonus).

## Prerequisites

- Docker Desktop (for Kafka)
- Python 3.9+ (3.11 recommended)
- Java 8, 11, or 17 (PySpark 3.5 supports all three; tested on Java 11)

```bash
brew install openjdk@17        # or @11 / @8
export JAVA_HOME=$(/usr/libexec/java_home -v17)
java -version                  # confirm
```

## Setup

```bash
# 1. Python environment
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Start Kafka + create topics (ratings, recommendations, alerts)
docker compose up -d
docker compose logs kafka-init       # confirm topics created

# 3. Download MovieLens 1M (~6 MB)
python src/download_data.py

# 4. Train ALS (one-time, ~1–2 min)
python src/als_train.py
```

After step 4 you should see RMSE printed and a populated `models/` directory.

## Run the streaming demo

Open four terminals (all with the venv activated and at the project root):

```bash
# Terminal A — Spark Structured Streaming
PYTHONPATH=src spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --master 'local[*]' \
  src/streaming_app.py

# Terminal B — producer (replay holdout @ 50x, with periodic bursts)
PYTHONPATH=src python src/producer.py --speed 50

# Terminal C — watch the recommendations topic
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic recommendations \
  --property print.key=true --max-messages 10

# Terminal D — watch the alerts topic (and measure latency)
docker compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic alerts --max-messages 10
PYTHONPATH=src python src/measure_latency.py --duration 60

# Terminal E — live dashboard (bonus, +2 pts)
PYTHONPATH=src .venv/bin/streamlit run src/dashboard.py
# Then open http://localhost:8501 in a browser
```

## Verifying the rubric

| Rubric item | Where it lives |
|---|---|
| ALS + RMSE evaluation | `src/als_train.py`, `models/training_metrics.txt` |
| RMSE tuning fallback | auto-runs in `als_train.py` if RMSE > 1.5 |
| Kafka with ≥ 2 partitions | `docker-compose.yml` (3 partitions on `ratings`) |
| Spark Structured Streaming | `src/streaming_app.py` |
| Window 30s slide 10s | `WINDOW_SIZE` / `WINDOW_SLIDE` constants |
| Custom metric | `trending_score` |
| Late data handling | `withWatermark(event_time, '1 minute')` — events past watermark are dropped |
| Top-5 recs from streaming user | `run_recommendation_branch` |
| Latency < 5s (bonus) | `src/measure_latency.py` (p95 target) |
| Alerts | trending + high_rating + user_burst → Kafka topic `alerts` |
| Dashboard (bonus +2) | `src/dashboard.py` — Streamlit, 5 panels |

## Project layout

```
Mini project 3/
├── docker-compose.yml
├── requirements.txt
├── src/
│   ├── common/schema.py
│   ├── download_data.py
│   ├── als_train.py
│   ├── producer.py
│   ├── streaming_app.py
│   └── measure_latency.py
├── data/ml-1m/               # downloaded
├── models/                   # ALS output (factors + model)
├── checkpoints/              # Spark streaming checkpoints
└── report/report.md          # write-up
```

## Troubleshooting

- **`KafkaError: NoBrokersAvailable`** — wait a few seconds after `docker compose up -d`, then retry. The init container creates topics only after the broker is healthy.
- **`org.apache.kafka:kafka-clients` not found** — make sure you pass `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` to `spark-submit`. Match the `_2.12` suffix to Spark's Scala version.
- **`JAVA_HOME` errors** — ensure Java 17 is active: `java -version` should print 17.x.
- **No recommendations appear** — the streaming app starts with `startingOffsets=latest`, so start it **before** the producer.

## Clean up

```bash
docker compose down -v       # stop Kafka, delete volumes
rm -rf checkpoints/ models/  # start fresh
```
