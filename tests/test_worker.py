import json

from conftest import make_post

from modpipe.models import Action, Post
from modpipe.moderator import Moderator
from modpipe.sink import MemorySink
from modpipe.worker import process_batch


class FakeMsg:
    def __init__(self, value, headers=None, offset=0):
        self._v, self._h, self._o = value, headers, offset

    def value(self): return self._v
    def headers(self): return self._h
    def error(self): return None
    def topic(self): return "posts"
    def partition(self): return 0
    def offset(self): return self._o


class Recorder:
    def __init__(self):
        self.sent = []

    def __call__(self, topic, key, value, headers):
        self.sent.append((topic, key, value, dict(headers)))


def run(posts_or_raw, engine, model):
    msgs = [FakeMsg(p.to_json() if isinstance(p, Post) else p, offset=i) for i, p in enumerate(posts_or_raw)]
    sink, pub = MemorySink(), Recorder()
    res = process_batch(msgs, Moderator(engine, model), sink, pub, "moderation.decisions", "posts.dlq")
    return res, sink, pub


def test_actions_follow_thresholds(engine, model):
    res, sink, pub = run([
        make_post("Does anyone else love the sunset?", user="a"),
        make_post("you are such a pathetic loser", user="b"),
        make_post("I'm going to hurt you", user="c"),
    ], engine, model)
    actions = [v.action for v in res.verdicts]
    assert actions[0] is Action.ALLOW
    assert actions[1] in (Action.REVIEW, Action.BLOCK)
    assert actions[2] is Action.BLOCK
    assert len(sink.rows) == 3  # every decision is stored, including allows
    assert [t for t, *_ in pub.sent] == ["moderation.decisions"] * 2  # only flagged ones are published


def test_published_decision_is_valid_json(engine, model):
    _, _, pub = run([make_post("free crypto giveaway", user="z")], engine, model)
    _topic, key, value, _ = pub.sent[0]
    body = json.loads(value)
    assert body["action"] in ("review", "block") and "scam" in body["categories"]
    assert key == body["event_id"].encode()


def test_malformed_messages_go_to_dlq(engine, model):
    res, sink, pub = run([b"not json", b'{"event_id": "x"}', make_post("hello there friends")], engine, model)
    assert res.dead_letters == 2
    assert len(sink.rows) == 1
    dlq = [s for s in pub.sent if s[0] == "posts.dlq"]
    assert len(dlq) == 2 and all("error" in s[3] for s in dlq)


def test_model_score_is_a_rule_hit_when_high(engine, model):
    res, _, _ = run([make_post("nobody wants you here, clown", user="q")], engine, model)
    v = res.verdicts[0]
    assert v.ml_score >= engine.thresholds.review
    assert "ml_toxicity" in {h.rule_id for h in v.rule_hits}
    assert v.to_row()["categories"] == ["toxicity"]


def test_works_without_model(engine):
    res, _, _ = run([make_post("I'm going to hurt you")], engine, None)
    assert res.verdicts[0].action is Action.BLOCK and res.verdicts[0].model_version == "none"
