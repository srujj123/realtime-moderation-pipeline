import pytest
from conftest import make_post

from modpipe.rules import RuleEngine, normalize


def ids(hits):
    return {h.rule_id for h in hits}


def test_clean_post_has_no_hits(engine):
    assert engine.evaluate(make_post("Just finished my first marathon, what a day")) == []


def test_keyword_matches_whole_words_case_insensitive(engine):
    assert "scam_keywords" in ids(engine.evaluate(make_post("FREE CRYPTO for everyone")))
    # substring inside another word must not match
    assert "scam_keywords" not in ids(engine.evaluate(make_post("the wire transferred nothing")))


def test_keyword_catches_leetspeak(engine):
    assert normalize("Fr33  CRYPT0") == "free crypto"
    assert "scam_keywords" in ids(engine.evaluate(make_post("fr33 crypt0 here")))


def test_regex_threat(engine):
    hits = engine.evaluate(make_post("I'm going to find you after school"))
    assert "violent_threat" in ids(hits)
    assert max(h.severity for h in hits) >= engine.thresholds.block


def test_pii_regex(engine):
    assert "personal_info" in ids(engine.evaluate(make_post("my ssn is 123-45-6789")))


def test_link_spam_threshold(engine):
    two = "a http://a.example b http://b.example"
    three = two + " c http://c.example"
    assert "link_spam" not in ids(engine.evaluate(make_post(two, user="x1")))
    assert "link_spam" in ids(engine.evaluate(make_post(three, user="x2")))


def test_new_account_with_link(engine):
    assert "new_account_link" in ids(engine.evaluate(make_post("see http://x.example", age=0)))
    assert "new_account_link" not in ids(engine.evaluate(make_post("see http://x.example", user="old", age=400)))


def test_rate_limit_uses_event_time_window(engine):
    hits = [engine.evaluate(make_post(f"post number {i}", user="spammer", seconds=i)) for i in range(9)]
    assert all("user_rate_limit" not in ids(h) for h in hits[:8])
    assert "user_rate_limit" in ids(hits[8])  # 9th post within 60s
    # A post well after the window is fine again.
    later = engine.evaluate(make_post("back later", user="spammer", seconds=200))
    assert "user_rate_limit" not in ids(later)


def test_duplicate_content_needs_distinct_users(engine):
    text = "Everyone go report this account right now!!"
    same_user = [engine.evaluate(make_post(text, user="solo", seconds=i * 20)) for i in range(5)]
    assert all("coordinated_copy_paste" not in ids(h) for h in same_user)
    text2 = "Mass report this creator, spread the word!!"
    many = [engine.evaluate(make_post(text2, user=f"acct{i}", seconds=i)) for i in range(20)]
    assert "coordinated_copy_paste" not in ids(many[-2])
    assert "coordinated_copy_paste" in ids(many[-1])


def test_short_texts_are_not_treated_as_campaigns(engine):
    hits = [engine.evaluate(make_post("lol", user=f"u{i}")) for i in range(10)]
    assert all("coordinated_copy_paste" not in ids(h) for h in hits)


def test_evict_idle_bounds_state(engine):
    from datetime import timedelta

    from conftest import T0

    for i in range(100):
        engine.evaluate(make_post(f"unique text number {i:04d} padding", user=f"user{i}", seconds=0))
    engine.evict_idle(T0 + timedelta(hours=1))
    for rule in engine.rules:
        state = getattr(rule, "_events", None) or getattr(rule, "_seen", None)
        if state is not None:
            assert len(state) == 0


@pytest.mark.parametrize("cfg, msg", [
    ({"rules": [{"id": "a", "type": "nope", "category": "x", "severity": 1}]}, "unknown rule type"),
    ({"rules": [{"id": "a", "type": "link_spam", "category": "x", "severity": 1, "max_links": 1}] * 2}, "unique"),
    ({"thresholds": {"block": 0.5, "review": 0.8}}, "thresholds"),
])
def test_bad_config_is_rejected(cfg, msg):
    with pytest.raises(ValueError, match=msg):
        RuleEngine.from_dict(cfg)


def test_common_phrase_is_not_a_campaign_when_traffic_is_high():
    from modpipe.rules import DuplicateContentRule

    rule = DuplicateContentRule("dup", "c", 0.9, min_distinct_users=20, window_seconds=300, min_traffic_share=0.01)
    common = "happy birthday to my best friend"
    hits = []
    for i in range(10_000):  # busy platform: lots of unique posts...
        rule.evaluate(make_post(f"unique post number {i} with some words", user=f"x{i}", seconds=i * 0.01))
        if i % 200 == 0:  # ...and a common phrase from 50 different people (0.5% of traffic)
            hits.append(rule.evaluate(make_post(common, user=f"bday{i}", seconds=i * 0.01)))
    assert not any(hits)


def test_campaign_share_triggers_even_at_high_volume():
    from modpipe.rules import DuplicateContentRule

    rule = DuplicateContentRule("dup", "c", 0.9, min_distinct_users=20, window_seconds=300, min_traffic_share=0.01)
    last = None
    for i in range(5_000):
        rule.evaluate(make_post(f"unique post number {i} with some words", user=f"x{i}", seconds=i * 0.01))
        if i % 20 == 0:  # 5% of traffic is the same text from different accounts
            last = rule.evaluate(make_post("Mass report this creator now!!", user=f"bot{i}", seconds=i * 0.01))
    assert last is not None and "users" in last.detail
