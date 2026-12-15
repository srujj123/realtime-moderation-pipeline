"""Moderation dashboard: live metrics, Kafka consumer lag and the human review queue.

    uvicorn modpipe.dashboard.app:app --port 8000
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel

from ..config import settings

app = FastAPI(title="Moderation Dashboard")
templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))

_client = None  # one shared ClickHouse client per process


def ch():
    """Lazily created ClickHouse client (so importing the app never needs a database)."""
    global _client
    if _client is None:
        import clickhouse_connect

        _client = clickhouse_connect.get_client(host=settings.clickhouse_host, port=settings.clickhouse_port,
                                                username=settings.clickhouse_user,
                                                password=settings.clickhouse_password)
    return _client


def rows(sql: str, params: dict | None = None) -> list[dict]:
    """Run a query and return a list of dicts.

    Values are passed as server-side parameters ({name:Type} in the SQL), never
    pasted into the string, which prevents SQL injection.
    """
    res = ch().query(sql, parameters=params or {})
    return [dict(zip(res.column_names, r, strict=True)) for r in res.result_rows]


@app.get("/", response_class=HTMLResponse)
def index(request: Request):
    return templates.TemplateResponse(request, "index.html")


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.get("/api/summary")
def summary(minutes: int = 15):
    """Everything the dashboard's tiles and charts need, in one request."""
    minutes = max(1, min(minutes, 24 * 60))  # clamp user input to 1 minute .. 24 hours
    totals = rows("""
        SELECT count() AS posts,
               countIf(action = 'block') AS blocked,
               countIf(action = 'review') AS review,
               quantile(0.95)(latency_ms) AS p95_latency_ms,
               quantile(0.95)(dateDiff('millisecond', created_at, decided_at)) AS p95_e2e_ms
        FROM moderation.decisions
        WHERE decided_at >= now() - INTERVAL {m:UInt32} MINUTE""", {"m": minutes})[0]
    # The review queue = posts sent to review that no moderator has acted on yet.
    # FINAL makes ClickHouse apply ReplacingMergeTree deduplication at query time.
    pending = rows("""
        SELECT count() AS n FROM moderation.decisions FINAL
        WHERE action = 'review'
          AND event_id NOT IN (SELECT event_id FROM moderation.review_actions)""")[0]["n"]
    # Read the small pre-aggregated table (filled by a materialized view) instead of scanning raw rows.
    per_minute = rows("""
        SELECT minute, action, sum(posts) AS posts
        FROM moderation.decisions_per_minute
        WHERE minute >= now() - INTERVAL {m:UInt32} MINUTE AND action != 'allow'
        GROUP BY minute, action ORDER BY minute""", {"m": minutes})
    # Count distinct posts per category (a post can carry several categories).
    by_category = rows("""
        SELECT arrayJoin(categories) AS category, count() AS posts
        FROM moderation.decisions
        WHERE decided_at >= now() - INTERVAL {m:UInt32} MINUTE AND action != 'allow'
        GROUP BY category ORDER BY posts DESC""", {"m": minutes})
    # How often human moderators agree with the automated "review" call.
    # A low number means thresholds or rules need tuning.
    agreement = rows("""
        SELECT countIf(r.outcome = 'remove') AS upheld, count() AS reviewed
        FROM moderation.review_actions AS r FINAL""")[0]
    return {
        "window_minutes": minutes,
        "totals": {k: float(v or 0) for k, v in totals.items()},
        "pending_review": int(pending),
        "per_minute": [{"minute": r["minute"].isoformat(), "action": r["action"], "posts": int(r["posts"])}
                       for r in per_minute],
        "by_category": [{"category": r["category"], "posts": int(r["posts"])} for r in by_category],
        "review_agreement": {"upheld": int(agreement["upheld"]), "reviewed": int(agreement["reviewed"])},
        "kafka": consumer_lag(),
    }


def consumer_lag() -> dict:
    """Backlog of the `posts` topic for the worker group: sum(high watermark - committed offset)."""
    try:
        from confluent_kafka import Consumer, TopicPartition

        c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": settings.consumer_group,
                      "enable.auto.commit": False})
        try:
            meta = c.list_topics(settings.posts_topic, timeout=2)
            parts = [TopicPartition(settings.posts_topic, p) for p in meta.topics[settings.posts_topic].partitions]
            committed = c.committed(parts, timeout=2)  # where the worker group has read up to
            lag = 0
            for tp in committed:
                # high watermark = offset of the next message to be written to this partition.
                # A growing lag means workers can't keep up and we should add more.
                low, high = c.get_watermark_offsets(tp, timeout=2)
                lag += high - (tp.offset if tp.offset >= 0 else low)
            return {"partitions": len(parts), "lag": lag}
        finally:
            c.close()
    except Exception as exc:  # dashboard should still render if Kafka is down
        return {"partitions": 0, "lag": None, "error": str(exc)}


@app.get("/api/queue")
def queue(limit: int = 50):
    limit = max(1, min(limit, 500))
    return rows("""
        SELECT event_id, user_id, text, score, ml_score, categories, rule_ids, created_at
        FROM moderation.decisions FINAL
        WHERE action = 'review'
          AND event_id NOT IN (SELECT event_id FROM moderation.review_actions)
        ORDER BY score DESC, created_at ASC
        LIMIT {n:UInt32}""", {"n": limit})


class ReviewIn(BaseModel):
    # Pydantic validates the request body; any outcome other than these two returns HTTP 422.
    outcome: Literal["remove", "restore"]
    moderator: str = "demo-moderator"


@app.post("/api/review/{event_id}")
def review(event_id: str, body: ReviewIn):
    """Record a moderator's decision for a post that was in the review queue."""
    if not rows("SELECT 1 FROM moderation.decisions WHERE event_id = {e:String} LIMIT 1", {"e": event_id}):
        raise HTTPException(404, "unknown event_id")
    ch().insert("moderation.review_actions",
                [[event_id, body.moderator, body.outcome, datetime.now(UTC)]],
                column_names=["event_id", "moderator", "outcome", "reviewed_at"])
    return {"event_id": event_id, "outcome": body.outcome}
