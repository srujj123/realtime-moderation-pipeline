"""Runtime settings, read from environment variables (12-factor style)."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    # Every setting has a default for running locally, and can be overridden with an
    # environment variable (docker-compose.yml sets the in-container values).
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    posts_topic: str = os.getenv("POSTS_TOPIC", "posts")
    decisions_topic: str = os.getenv("DECISIONS_TOPIC", "moderation.decisions")
    dlq_topic: str = os.getenv("DLQ_TOPIC", "posts.dlq")
    consumer_group: str = os.getenv("CONSUMER_GROUP", "moderation-worker")
    clickhouse_host: str = os.getenv("CLICKHOUSE_HOST", "localhost")
    clickhouse_port: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    clickhouse_user: str = os.getenv("CLICKHOUSE_USER", "default")
    clickhouse_password: str = os.getenv("CLICKHOUSE_PASSWORD", "")
    rules_path: str = os.getenv("RULES_PATH", "config/rules.yaml")
    model_path: str = os.getenv("MODEL_PATH", "models/toxicity.joblib")
    # Micro-batch tuning: up to BATCH_SIZE posts per batch, waiting at most BATCH_TIMEOUT_S to fill one.
    batch_size: int = int(os.getenv("BATCH_SIZE", "200"))
    batch_timeout_s: float = float(os.getenv("BATCH_TIMEOUT_S", "0.1"))


settings = Settings()
