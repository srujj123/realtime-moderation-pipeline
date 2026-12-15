"""End-to-end test against the running docker compose stack.

    docker compose up -d --build
    pytest -m integration

Sends known posts to Kafka, then waits for their decisions to appear in ClickHouse.
"""

import time
import uuid
from datetime import UTC, datetime

import pytest

from modpipe.models import Post

pytestmark = pytest.mark.integration


def test_posts_flow_from_kafka_to_clickhouse():
    import clickhouse_connect
    from confluent_kafka import Producer

    run = uuid.uuid4().hex[:8]  # unique prefix so this run's rows can't collide with old ones
    cases = {
        f"{run}-ok": ("Who else is excited about the concert?", "allow"),
        f"{run}-threat": ("I'm going to hurt you", "block"),
        f"{run}-scam": ("dm me for giveaway, free crypto", "review"),
    }
    producer = Producer({"bootstrap.servers": "localhost:9092"})
    for event_id, (text, _) in cases.items():
        post = Post(event_id=event_id, user_id=f"it-{event_id}", text=text, created_at=datetime.now(UTC))
        producer.produce("posts", key=post.user_id.encode(), value=post.to_json())
    producer.produce("posts", key=b"junk", value=b"{broken json")  # should land in the DLQ, not crash anything
    assert producer.flush(10) == 0

    ch = clickhouse_connect.get_client(host="localhost", port=8123, username="modpipe", password="modpipe")
    deadline = time.time() + 60
    found = {}
    while time.time() < deadline and len(found) < len(cases):
        res = ch.query("SELECT event_id, action FROM moderation.decisions FINAL WHERE startsWith(event_id, {r:String})",
                       parameters={"r": run})
        found = dict(res.result_rows)
        time.sleep(1)

    assert found == {eid: action for eid, (_, action) in cases.items()}
