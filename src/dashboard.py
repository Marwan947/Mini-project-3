"""Streamlit dashboard for the real-time recommendation system.

Consumes 3 Kafka topics in a background thread and renders 4 panels:
  1. Latest top-5 recommendations (per user)
  2. Trending items leaderboard (rolling 5-min window)
  3. Live alerts feed (trending / high_rating / user_burst)
  4. Streaming metrics chart (events-per-second, latency)

Run:
  PYTHONPATH=src .venv/bin/streamlit run src/dashboard.py
"""
import json
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st
from kafka import KafkaConsumer

from common.schema import (
    KAFKA_BOOTSTRAP,
    TOPIC_ALERTS,
    TOPIC_RATINGS,
    TOPIC_RECOMMENDATIONS,
)

REFRESH_SECONDS = 1.5
MAX_EVENTS = 5000
MAX_RECS = 200
MAX_ALERTS = 200


@dataclass
class LiveState:
    """Thread-safe shared state — single writer (consumer thread), many readers."""
    ratings: deque = field(default_factory=lambda: deque(maxlen=MAX_EVENTS))
    recommendations: deque = field(default_factory=lambda: deque(maxlen=MAX_RECS))
    alerts: deque = field(default_factory=lambda: deque(maxlen=MAX_ALERTS))
    item_counts: dict = field(default_factory=lambda: defaultdict(int))
    item_sums: dict = field(default_factory=lambda: defaultdict(float))
    started_at: float = field(default_factory=time.time)
    lock: threading.Lock = field(default_factory=threading.Lock)


def consume_loop(state: LiveState):
    """Consume all 3 topics in one consumer; runs forever in a background thread."""
    consumer = KafkaConsumer(
        TOPIC_RATINGS, TOPIC_RECOMMENDATIONS, TOPIC_ALERTS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        group_id=f"dashboard-{int(time.time())}",
    )
    for msg in consumer:
        v = msg.value
        with state.lock:
            if msg.topic == TOPIC_RATINGS:
                v["_recv_ms"] = int(time.time() * 1000)
                state.ratings.append(v)
                state.item_counts[v["item_id"]] += 1
                state.item_sums[v["item_id"]] += v["rating"]
            elif msg.topic == TOPIC_RECOMMENDATIONS:
                latency = (v.get("spark_emit_ms", 0)
                           - (v.get("producer_emit_ms") or v.get("spark_emit_ms", 0)))
                v["_latency_ms"] = latency
                state.recommendations.append(v)
            elif msg.topic == TOPIC_ALERTS:
                v["_recv_ms"] = int(time.time() * 1000)
                state.alerts.append(v)


@st.cache_resource
def get_state() -> LiveState:
    state = LiveState()
    t = threading.Thread(target=consume_loop, args=(state,), daemon=True)
    t.start()
    return state


def snapshot(state: LiveState) -> dict:
    with state.lock:
        return {
            "ratings": list(state.ratings),
            "recommendations": list(state.recommendations),
            "alerts": list(state.alerts),
            "item_counts": dict(state.item_counts),
            "item_sums": dict(state.item_sums),
            "uptime": time.time() - state.started_at,
        }


def main():
    st.set_page_config(page_title="Movie Rec — Live", layout="wide",
                       initial_sidebar_state="collapsed")
    st.title("Real-Time Movie Recommendation Dashboard")
    state = get_state()
    data = snapshot(state)

    n_ratings = len(data["ratings"])
    n_recs = len(data["recommendations"])
    n_alerts = len(data["alerts"])
    uptime = data["uptime"]
    rps = n_ratings / max(uptime, 1)

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Events seen", f"{n_ratings:,}")
    c2.metric("Events/sec", f"{rps:.1f}")
    c3.metric("Recommendations", f"{n_recs:,}")
    c4.metric("Alerts", f"{n_alerts:,}")
    if data["recommendations"]:
        latencies = [r["_latency_ms"] for r in data["recommendations"]
                     if r.get("_latency_ms", 0) > 0]
        p95 = sorted(latencies)[int(len(latencies) * 0.95)] if latencies else 0
        c5.metric("p95 latency", f"{p95:,} ms")
    else:
        c5.metric("p95 latency", "—")

    st.markdown("---")
    left, right = st.columns(2)

    with left:
        st.subheader("🎬 Trending items (live)")
        if data["item_counts"]:
            rows = []
            for item_id, cnt in data["item_counts"].items():
                avg = data["item_sums"][item_id] / cnt if cnt else 0
                rows.append({
                    "item_id": item_id,
                    "events": cnt,
                    "avg_rating": round(avg, 2),
                    "score": round(cnt * avg, 1),
                })
            df = pd.DataFrame(rows).sort_values("score", ascending=False).head(10)
            st.dataframe(df, use_container_width=True, hide_index=True)
        else:
            st.info("Waiting for events ...")

    with right:
        st.subheader("🎯 Latest top-5 recommendations")
        if data["recommendations"]:
            recent = data["recommendations"][-10:][::-1]
            rows = [{
                "user_id": r["user_id"],
                "top_5": ", ".join(str(x) for x in r["recommendations"]),
                "source": r.get("source", "?"),
                "latency_ms": r.get("_latency_ms", 0),
            } for r in recent]
            st.dataframe(pd.DataFrame(rows), use_container_width=True,
                         hide_index=True)
        else:
            st.info("Waiting for recommendations ...")

    st.markdown("---")
    left2, right2 = st.columns(2)

    with left2:
        st.subheader("🚨 Live alerts feed")
        if data["alerts"]:
            rows = []
            for a in data["alerts"][-20:][::-1]:
                rows.append({
                    "type": a.get("type"),
                    "item/user": a.get("item_id") or a.get("user_id"),
                    "score": (a.get("trending_score")
                              or a.get("avg_rating")
                              or a.get("event_count")),
                    "window_end": a.get("window_end", ""),
                })
            st.dataframe(pd.DataFrame(rows), use_container_width=True,
                         hide_index=True)
        else:
            st.info("Waiting for alerts ...")

    with right2:
        st.subheader("📈 Latency distribution")
        if data["recommendations"]:
            lats = [r["_latency_ms"] for r in data["recommendations"]
                    if 0 < r.get("_latency_ms", 0) < 30000]
            if lats:
                fig = px.histogram(
                    x=lats, nbins=30,
                    labels={"x": "end-to-end latency (ms)"},
                    title=f"n={len(lats)}, p95={sorted(lats)[int(len(lats)*0.95)]} ms",
                )
                fig.add_vline(x=5000, line_dash="dash", line_color="red",
                              annotation_text="5s target")
                fig.update_layout(height=300, margin=dict(l=10, r=10, t=40, b=10))
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("No latency samples yet")
        else:
            st.info("Waiting for recommendations ...")

    st.caption(
        f"Uptime: {uptime:.0f}s · "
        f"Kafka: `{KAFKA_BOOTSTRAP}` · "
        f"Auto-refresh: {REFRESH_SECONDS}s"
    )

    time.sleep(REFRESH_SECONDS)
    st.rerun()


if __name__ == "__main__":
    main()
