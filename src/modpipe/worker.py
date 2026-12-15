"""Streaming moderation worker.

The main loop, for every micro-batch:

    consume from `posts`
      -> parse (bad payloads go to the dead-letter topic `posts.dlq`)
      -> rules + ML (see moderator.py)
      -> write ALL decisions to ClickHouse
      -> publish non-allowed decisions to `moderation.decisions`
      -> commit Kafka offsets

Delivery guarantee: offsets are committed only after the ClickHouse write and
the Kafka publish succeed. If the worker crashes halfway, Kafka redelivers the
batch to whichever worker takes over the partition, so nothing is lost
("at-least-once"). The ClickHouse table deduplicates replays by event_id, so
the stored result ends up effectively exactly-once.

To scale out, run more workers with the same consumer group. Kafka spreads the
partitions of `posts` across them (so at most one worker per partition).
"""

from __future__ import annotations

import json
import logging
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Protocol

from opentelemetry import trace
from opentelemetry.trace import Link, SpanKind

from .classifier import ToxicityModel
from .config import settings
from .models import Action, Post, Verdict
from .moderator import Moderator
from .rules import RuleEngine
from .sink import ClickHouseSink, DecisionSink
from .tracing import extract_context, init_tracing, inject_headers

log = logging.getLogger("modpipe.worker")
tracer = trace.get_tracer("modpipe.worker")


class Message(Protocol):
    """The subset of confluent_kafka.Message the worker uses.

    Declaring it as a Protocol lets tests pass simple fake messages without a
    real Kafka broker.
    """

    def value(self) -> bytes | None: ...
    def headers(self) -> list[tuple[str, bytes]] | None: ...
    def error(self): ...
    def topic(self) -> str: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...


# Signature of the function used to send a message: (topic, key, value, headers).
# Injected as a parameter so tests can record messages instead of sending them.
Publish = Callable[[str, bytes, bytes, list[tuple[str, bytes]]], None]


@dataclass
class BatchResult:
    verdicts: list[Verdict] = field(default_factory=list)
    dead_letters: int = 0  # how many messages in this batch could not be parsed


def process_batch(msgs: list[Message], moderator: Moderator, sink: DecisionSink, publish: Publish,
                  decisions_topic: str, dlq_topic: str) -> BatchResult:
    """Handle one micro-batch end to end. Pure logic: no Kafka client calls in here."""
    result = BatchResult()
    posts: list[Post] = []
    contexts = []  # trace context from each message's headers, aligned with `posts`

    # --- 1. Parse. One bad message must never crash the worker or block the partition. ---
    for m in msgs:
        if m.error():
            # Broker-level events (e.g. reached end of partition). Log and move on.
            log.warning("kafka error: %s", m.error())
            continue
        try:
            posts.append(Post.from_json(m.value() or b""))
            contexts.append(extract_context(m.headers()))
        except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            # Dead-letter queue: park the raw bytes plus the error and its source
            # location, so someone can inspect or replay it later.
            result.dead_letters += 1
            publish(dlq_topic, b"", m.value() or b"",
                    [("error", str(exc).encode()), ("source", f"{m.topic()}/{m.partition()}/{m.offset()}".encode())])
    if not posts:
        return result

    # --- 2. Trace the batch. ---
    # A batch mixes posts from many producer traces. The OpenTelemetry convention
    # for batch consumers is one span with a *link* to each message's trace.
    links = [Link(span_ctx) for ctx in contexts
             if (span_ctx := trace.get_current_span(ctx).get_span_context()).is_valid]
    with tracer.start_as_current_span("worker.process_batch", kind=SpanKind.CONSUMER, links=links) as span:
        span.set_attribute("messaging.batch.message_count", len(posts))

        # --- 3. Decide. ---
        verdicts = moderator.moderate_batch(posts)

        # --- 4. Store every decision (including "allow") for analytics and audits. ---
        with tracer.start_as_current_span("clickhouse.insert"):
            sink.write(verdicts)  # one bulk insert per batch; ClickHouse prefers few large inserts

        # --- 5. Publish flagged decisions for downstream systems (takedown service, notifications...). ---
        flagged = 0
        for v, ctx in zip(verdicts, contexts, strict=True):
            # One span per post, parented to the producer's span (context=ctx), so
            # each post also has its own end-to-end trace in Jaeger.
            with tracer.start_as_current_span("post.decision", context=ctx, kind=SpanKind.CONSUMER) as ps:
                ps.set_attribute("moderation.action", v.action.value)
                ps.set_attribute("moderation.score", v.score)
                ps.set_attribute("moderation.rules", ",".join(h.rule_id for h in v.rule_hits))
                if v.action is not Action.ALLOW:
                    flagged += 1
                    payload = json.dumps({**v.to_row(), "created_at": v.post.created_at.isoformat(),
                                          "decided_at": datetime.now(UTC).isoformat()}).encode()
                    # Key by event_id; inject_headers() carries the trace on to the next consumer.
                    publish(decisions_topic, v.post.event_id.encode(), payload, inject_headers())
        span.set_attribute("moderation.flagged", flagged)
    result.verdicts = verdicts
    return result


def run() -> None:  # pragma: no cover - exercised by docker compose / integration test
    """Process entry point: wire up real Kafka/ClickHouse clients and loop forever."""
    from confluent_kafka import Consumer, Producer

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    init_tracing("moderation-worker")

    # Load policy and model once at startup (both are read-only afterwards).
    engine = RuleEngine.from_yaml(settings.rules_path)
    model = ToxicityModel.load(settings.model_path)
    moderator = Moderator(engine, model)
    sink = ClickHouseSink(settings.clickhouse_host, settings.clickhouse_port,
                          settings.clickhouse_user, settings.clickhouse_password)

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": settings.consumer_group,  # workers sharing a group id split the partitions
        "enable.auto.commit": False,  # we commit manually, only after a batch is safely stored
        "auto.offset.reset": "earliest",  # a brand-new group starts from the oldest message
        # Cooperative rebalancing: when a worker joins or leaves, the others keep
        # processing their partitions instead of all pausing ("stop the world").
        "partition.assignment.strategy": "cooperative-sticky",
    })
    producer = Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "enable.idempotence": True,  # broker drops duplicate sends caused by retries
        "linger.ms": 20,  # wait up to 20 ms to group messages into bigger, more efficient requests
        "compression.type": "lz4",
    })

    def publish(topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]) -> None:
        producer.produce(topic, key=key or None, value=value, headers=headers)
        producer.poll(0)  # serve delivery callbacks without blocking

    consumer.subscribe([settings.posts_topic])
    log.info("worker started: rules=%d model=%s", len(engine.rules), model.version)

    # Graceful shutdown: `docker compose stop` sends SIGTERM. We finish the
    # current batch, commit, and exit cleanly instead of dying mid-write.
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    processed, window_start, last_evict = 0, time.monotonic(), time.monotonic()
    counts = {a.value: 0 for a in Action}  # running totals per action, for the log line
    try:
        while running:
            # Micro-batching: return as soon as batch_size messages are ready, or
            # after batch_timeout_s, whichever comes first. Bigger batches = more
            # throughput; shorter timeout = lower latency.
            msgs = consumer.consume(num_messages=settings.batch_size, timeout=settings.batch_timeout_s)
            if not msgs:
                continue
            res = process_batch(msgs, moderator, sink, publish, settings.decisions_topic, settings.dlq_topic)
            producer.flush(10)  # make sure flagged decisions/DLQ messages actually reached Kafka...
            consumer.commit(asynchronous=False)  # ...and only then mark the batch as done

            # Lightweight throughput logging every 10 seconds.
            processed += len(res.verdicts)
            for v in res.verdicts:
                counts[v.action.value] += 1
            now = time.monotonic()
            if now - window_start >= 10:
                log.info("throughput=%.0f posts/s totals=%s dlq=%d", processed / (now - window_start), counts,
                         res.dead_letters)
                processed, window_start = 0, now
            # Once a minute, free memory held by stateful rules for idle users/texts.
            if now - last_evict >= 60:
                engine.evict_idle(datetime.now(UTC))
                last_evict = now
    finally:
        consumer.close()  # leaves the group promptly so partitions are reassigned fast
        producer.flush(10)
        provider = trace.get_tracer_provider()
        if hasattr(provider, "shutdown"):
            provider.shutdown()  # flush remaining spans to Jaeger
        log.info("worker stopped")


if __name__ == "__main__":
    run()
