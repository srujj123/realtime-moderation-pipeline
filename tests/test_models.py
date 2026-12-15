import json

import pytest
from conftest import make_post

from modpipe.models import Post


def test_roundtrip():
    p = make_post("hi", age=3)
    assert Post.from_json(p.to_json()) == p


def test_naive_timestamp_is_treated_as_utc():
    raw = json.dumps({"event_id": "1", "user_id": "u", "text": "t", "created_at": "2026-01-01T00:00:00"}).encode()
    assert Post.from_json(raw).created_at.tzinfo is not None


def test_missing_fields():
    with pytest.raises(ValueError, match="missing"):
        Post.from_json(b'{"event_id": "1"}')
