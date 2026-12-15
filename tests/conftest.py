from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from modpipe import synth
from modpipe.classifier import train
from modpipe.models import Post
from modpipe.rules import RuleEngine

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def make_post(text="hello world", user="u1", seconds=0, age=365, event_id=None):
    return Post(event_id=event_id or f"e-{user}-{seconds}-{abs(hash(text)) % 10_000}", user_id=user, text=text,
                created_at=T0 + timedelta(seconds=seconds), account_age_days=age)


@pytest.fixture
def engine():
    return RuleEngine.from_yaml(ROOT / "config" / "rules.yaml")


@pytest.fixture(scope="session")
def model():
    x, y = synth.labeled(1500, "train", seed=1)
    return train(x, y, version="test-model")
