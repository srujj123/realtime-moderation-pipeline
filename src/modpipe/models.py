"""Core data types shared by the producer, worker and dashboard.

Keeping these in one small module means every component agrees on exactly
what a "post" and a "decision" look like, and the serialization logic
(JSON on Kafka, rows in ClickHouse) lives in one place.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from enum import StrEnum


class Action(StrEnum):
    """What the pipeline decided to do with a post.

    StrEnum lets the enum be compared to and serialized as a
    plain string ("allow", "review", "block"), which is what we store in
    ClickHouse and publish to Kafka.
    """

    ALLOW = "allow"  # nothing wrong found, post stays up
    REVIEW = "review"  # uncertain, send to the human moderation queue
    BLOCK = "block"  # high confidence violation, remove automatically


@dataclass(frozen=True)  # frozen = immutable, so a post can't be changed by accident mid-pipeline
class Post:
    """A piece of user-generated content arriving on the `posts` Kafka topic."""

    event_id: str  # globally unique id (UUID); also the dedupe key in ClickHouse
    user_id: str  # author; used as the Kafka message key so a user's posts stay ordered
    text: str  # the content we moderate
    created_at: datetime  # event time (when the user posted), always timezone-aware UTC
    account_age_days: int = 365  # brand-new accounts posting links are a classic spam signal
    region: str = "US"  # kept for slicing metrics by market

    def to_json(self) -> bytes:
        """Serialize for Kafka. Kafka stores raw bytes, so we encode JSON as UTF-8."""
        d = asdict(self)
        d["created_at"] = self.created_at.isoformat()  # datetimes aren't JSON-native; use ISO-8601
        return json.dumps(d).encode()

    @classmethod
    def from_json(cls, raw: bytes) -> Post:
        """Parse a Kafka payload. Raises ValueError on bad input so the worker can dead-letter it."""
        d = json.loads(raw)
        # Fail loudly and specifically when required fields are missing; the error
        # message ends up in the dead-letter queue header, which helps debugging.
        missing = {"event_id", "user_id", "text", "created_at"} - d.keys()
        if missing:
            raise ValueError(f"post is missing fields: {sorted(missing)}")
        created = datetime.fromisoformat(d["created_at"])
        # Treat timestamps without a timezone as UTC instead of local time, so
        # time-window rules behave the same on every machine.
        if created.tzinfo is None:
            created = created.replace(tzinfo=UTC)
        return cls(
            event_id=str(d["event_id"]),
            user_id=str(d["user_id"]),
            text=str(d["text"]),
            created_at=created,
            account_age_days=int(d.get("account_age_days", 365)),
            region=str(d.get("region", "US")),
        )


@dataclass(frozen=True)
class RuleHit:
    """One signal that fired for a post (a rule match or a high ML score)."""

    rule_id: str  # which rule fired, e.g. "link_spam"
    category: str  # policy area, e.g. "spam", "violence"; used for dashboards
    severity: float  # 0..1, how confident/serious this signal is
    detail: str = ""  # human-readable explanation, e.g. "4 links"


@dataclass
class Verdict:
    """The pipeline's final decision for one post, plus everything that explains it."""

    post: Post
    action: Action
    score: float  # the combined score that was compared against the thresholds
    ml_score: float  # raw classifier probability, stored separately for model monitoring
    rule_hits: list[RuleHit] = field(default_factory=list)
    model_version: str = ""  # lets us compare decisions across model releases
    latency_ms: float = 0.0  # processing time per post inside the worker

    @property
    def categories(self) -> list[str]:
        # A post can trip several rules in the same category; report each category once.
        return sorted({h.category for h in self.rule_hits})

    def to_row(self) -> dict:
        """Flatten into a ClickHouse row for the `moderation.decisions` table."""
        return {
            "event_id": self.post.event_id,
            "user_id": self.post.user_id,
            "text": self.post.text,
            "region": self.post.region,
            "created_at": self.post.created_at,
            "decided_at": datetime.now(UTC),  # decided_at - created_at = end-to-end latency
            "action": self.action.value,
            "score": float(self.score),
            "ml_score": float(self.ml_score),
            "rule_ids": [h.rule_id for h in self.rule_hits],  # stored as Array(String) in ClickHouse
            "categories": self.categories,
            "model_version": self.model_version,
            "latency_ms": float(self.latency_ms),
        }
