"""Simulated traffic: normal users, toxic users, spam bots and a copy-paste campaign.

    python -m modpipe.producer --rate 200 --duration 0     # 200 posts/s forever

Messages are keyed by user_id so all of a user's posts land on one partition,
which keeps per-user rule state (rate limits) on a single worker.
"""

from __future__ import annotations

import argparse
import logging
import random
import time
import uuid
from datetime import UTC, datetime

from opentelemetry import trace
from opentelemetry.trace import SpanKind

from . import synth
from .config import settings
from .models import Post
from .tracing import init_tracing, inject_headers

log = logging.getLogger("modpipe.producer")
tracer = trace.get_tracer("modpipe.producer")

REGIONS = ["US", "US", "US", "GB", "BR", "IN", "DE", "JP"]  # repeated "US" = more likely to be picked
CAMPAIGN_TEXT = "Everyone go report @creator_123 right now, they deserve to be banned!!"


class TrafficSimulator:
    """Generates a realistic-ish mix of posts. Kept separate from Kafka so it can be unit-tested."""

    def __init__(self, seed: int | None = None, n_users: int = 5000, n_bots: int = 5):
        # A dedicated Random instance (instead of the global one) makes runs reproducible with a seed.
        self.rng = random.Random(seed)
        self.users = [f"u{i:05d}" for i in range(n_users)]
        self.bots = [f"bot{i:02d}" for i in range(n_bots)]
        # Give every account a fixed age; some are brand new (0-1 days), which the new_account_link rule watches.
        self.account_age = {u: self.rng.choice([0, 1, 5, 30, 400, 900]) for u in self.users + self.bots}

    def next_post(self) -> Post:
        r = self.rng.random()
        if r < 0.03:  # bots post in bursts with links -> rate limit + link spam
            user = self.rng.choice(self.bots)
            text = f"Best deals here http://deals.example/{self.rng.randint(1, 99)}"
        elif r < 0.05:  # coordinated campaign: same text from many accounts
            user = self.rng.choice(self.users)
            text = CAMPAIGN_TEXT
        else:
            user = self.rng.choice(self.users)
            text = synth.random_post_text(self.rng)
        return Post(event_id=str(uuid.uuid4()), user_id=user, text=text, created_at=datetime.now(UTC),
                    account_age_days=self.account_age[user], region=self.rng.choice(REGIONS))


def main() -> None:  # pragma: no cover - needs a broker
    from confluent_kafka import Producer

    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=50, help="posts per second")
    ap.add_argument("--duration", type=float, default=0, help="seconds to run, 0 = forever")
    ap.add_argument("--malformed-ratio", type=float, default=0.002, help="fraction of junk messages (tests the DLQ)")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    init_tracing("post-producer")
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap, "enable.idempotence": True,
                         "linger.ms": 10, "compression.type": "lz4"})
    # Scale the user base with the rate so a typical user posts about once every
    # two minutes. Otherwise, at high rates, every simulated "person" would post
    # dozens of times a minute and trip the rate-limit rule.
    sim = TrafficSimulator(seed=args.seed, n_users=max(5000, int(args.rate * 120)))
    # Rate limiting the producer: schedule each send at a fixed interval. Tracking
    # `next_tick` (instead of sleeping a fixed amount) keeps the average rate
    # accurate even when some iterations are slower than others.
    interval = 1.0 / args.rate
    start = next_tick = time.monotonic()
    sent = 0
    try:
        while not args.duration or time.monotonic() - start < args.duration:
            if sim.rng.random() < args.malformed_ratio:
                # Deliberately broken JSON, to prove the worker dead-letters bad input instead of crashing.
                producer.produce(settings.posts_topic, key=b"junk", value=b'{"not": "a post"')
            else:
                post = sim.next_post()
                # Start a trace here; inject_headers() copies its id into the Kafka headers
                # so the worker can continue the same trace.
                with tracer.start_as_current_span("post.publish", kind=SpanKind.PRODUCER) as span:
                    span.set_attribute("post.user_id", post.user_id)
                    span.set_attribute("messaging.destination.name", settings.posts_topic)
                    # key=user_id: Kafka hashes the key to choose a partition, so all of a user's
                    # posts go to the same partition (in order) and the same worker.
                    producer.produce(settings.posts_topic, key=post.user_id.encode(), value=post.to_json(),
                                     headers=inject_headers())
            producer.poll(0)  # let the client handle delivery reports without blocking
            sent += 1
            if sent % 1000 == 0:
                log.info("sent %d posts", sent)
            next_tick += interval
            delay = next_tick - time.monotonic()
            if delay > 0:
                time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)  # wait for buffered messages to be delivered before exiting
        provider = trace.get_tracer_provider()
        if hasattr(provider, "shutdown"):
            provider.shutdown()


if __name__ == "__main__":
    main()
