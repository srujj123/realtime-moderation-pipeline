"""Configurable rule engine.

Rules are declared in YAML (see config/rules.yaml) and compiled once at
startup into small objects with a single `evaluate(post) -> RuleHit | None`
method. Policy people can then change keywords or thresholds without
touching Python code.

There are two kinds of rules:

* Stateless rules (keyword, regex, link counting) look only at the post.
* Stateful rules (rate limit, duplicate detection) remember recent events in
  sliding time windows, keyed by user or by content hash.

Why stateful rules are correct with several workers: the producer uses
user_id as the Kafka message key, so every post from a given user lands on
the same partition, and each partition is read by exactly one worker. So all
of one user's posts are seen by the same worker, in order, and per-user state
can live in that worker's memory. (Duplicate detection spans users, so each
worker sees only its share of a campaign; see the README for how a real
system would handle that.)
"""

from __future__ import annotations

import hashlib
import re
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol

import yaml

from .models import Post, RuleHit

# Matches http(s) links and bare "www." links.
URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)

# Common character swaps people use to dodge keyword filters ("fr33 crypt0").
# str.maketrans builds a lookup table that str.translate applies in one pass.
_LEET = str.maketrans({"0": "o", "1": "i", "3": "e", "4": "a", "5": "s", "7": "t", "@": "a", "$": "s"})


def normalize(text: str) -> str:
    """Lowercase, undo simple leetspeak, and collapse runs of whitespace.

    Normalizing before matching means one keyword ("free crypto") also catches
    "FREE   CRYPTO" and "fr33 crypt0".
    """
    return " ".join(text.lower().translate(_LEET).split())


class Rule(Protocol):
    """Every rule type implements this interface (structural typing, no base class needed)."""

    rule_id: str
    category: str
    severity: float

    def evaluate(self, post: Post) -> RuleHit | None: ...


# --------------------------------------------------------------------------
# Stateless rules
# --------------------------------------------------------------------------


@dataclass
class KeywordRule:
    """Fires when any listed term appears as a whole word or phrase."""

    rule_id: str
    category: str
    severity: float
    terms: list[str]

    def __post_init__(self) -> None:
        # Compile all terms into ONE regex like r"\b(?:free crypto|wire transfer)\b".
        # One combined pattern is much faster than looping over terms per post.
        # re.escape stops terms containing ".", "?" etc. from acting as regex syntax.
        # \b (word boundary) prevents "wire transfer" from matching "wire transferred".
        alts = "|".join(re.escape(normalize(t)) for t in self.terms)
        self._re = re.compile(rf"\b(?:{alts})\b")

    def evaluate(self, post: Post) -> RuleHit | None:
        m = self._re.search(normalize(post.text))
        if m:
            return RuleHit(self.rule_id, self.category, self.severity, f"matched '{m.group(0)}'")
        return None


@dataclass
class RegexRule:
    """Fires when any of the configured regular expressions matches the raw text."""

    rule_id: str
    category: str
    severity: float
    patterns: list[str]

    def __post_init__(self) -> None:
        # Compile once at startup; compiling per post would waste CPU on the hot path.
        self._res = [re.compile(p, re.IGNORECASE) for p in self.patterns]

    def evaluate(self, post: Post) -> RuleHit | None:
        for r in self._res:
            if r.search(post.text):
                return RuleHit(self.rule_id, self.category, self.severity, f"pattern {r.pattern!r}")
        return None


@dataclass
class LinkSpamRule:
    """Fires when a post contains more than `max_links` URLs."""

    rule_id: str
    category: str
    severity: float
    max_links: int

    def evaluate(self, post: Post) -> RuleHit | None:
        n = len(URL_RE.findall(post.text))
        if n > self.max_links:
            return RuleHit(self.rule_id, self.category, self.severity, f"{n} links")
        return None


@dataclass
class NewAccountLinkRule:
    """Fires when a very new account posts any link (a common spam/scam pattern)."""

    rule_id: str
    category: str
    severity: float
    max_account_age_days: int

    def evaluate(self, post: Post) -> RuleHit | None:
        if post.account_age_days <= self.max_account_age_days and URL_RE.search(post.text):
            detail = f"account {post.account_age_days}d old with link"
            return RuleHit(self.rule_id, self.category, self.severity, detail)
        return None


# --------------------------------------------------------------------------
# Stateful rules (sliding windows)
# --------------------------------------------------------------------------


class RateLimitRule:
    """Flags a user who posts more than `max_posts` within `window_seconds`.

    Uses *event time* (post.created_at) rather than the wall clock, so results
    are the same whether we process posts live or replay old data from Kafka.
    """

    def __init__(self, rule_id: str, category: str, severity: float, max_posts: int, window_seconds: int):
        self.rule_id, self.category, self.severity = rule_id, category, severity
        self.max_posts, self.window = max_posts, window_seconds
        # user_id -> timestamps of that user's recent posts, oldest first.
        # deque gives O(1) append on the right and O(1) pop on the left.
        self._events: dict[str, deque[float]] = defaultdict(deque)

    def evaluate(self, post: Post) -> RuleHit | None:
        now = post.created_at.timestamp()
        q = self._events[post.user_id]
        q.append(now)
        # Slide the window: drop timestamps that are older than `window` seconds.
        while q and q[0] <= now - self.window:
            q.popleft()
        if len(q) > self.max_posts:
            return RuleHit(self.rule_id, self.category, self.severity, f"{len(q)} posts in {self.window}s")
        return None

    def evict_idle(self, now: datetime) -> int:
        """Forget users with no posts inside the window, so memory doesn't grow forever.

        Without this, a worker that has seen millions of users would keep a
        deque for every one of them. Returns how many users were removed.
        """
        cutoff = now.timestamp() - self.window
        idle = [u for u, q in self._events.items() if not q or q[-1] <= cutoff]
        for u in idle:
            del self._events[u]
        return len(idle)


class DuplicateContentRule:
    """Flags identical text posted by many *different* users in a short window.

    This catches copy-paste campaigns (coordinated harassment or spam), where
    many accounts post the same message. One user repeating themselves is a
    rate-limit problem, not a campaign, so we count distinct users.

    A text is flagged only when BOTH are true inside the window:
      1. at least `min_distinct_users` different users posted it, and
      2. it makes up at least `min_traffic_share` of all posts seen.

    Why the second check: on a busy platform, common phrases ("happy birthday!!")
    are naturally posted by thousands of people. A fixed user count alone would
    flag them as soon as traffic grows. A campaign stands out because one text
    suddenly takes up an unusually large *share* of traffic, and that share
    doesn't depend on overall volume.
    """

    def __init__(self, rule_id: str, category: str, severity: float, min_distinct_users: int, window_seconds: int,
                 min_traffic_share: float = 0.005):
        self.rule_id, self.category, self.severity = rule_id, category, severity
        self.min_users, self.window, self.min_share = min_distinct_users, window_seconds, min_traffic_share
        # content hash -> recent (timestamp, user_id) pairs for that exact text, oldest first.
        self._seen: dict[str, deque[tuple[float, str]]] = defaultdict(deque)
        # content hash -> {user_id: number of their posts in the window}. Kept in sync with
        # _seen so "how many distinct users?" is len(dict), O(1), instead of rebuilding a set
        # from a deque that can hold hundreds of thousands of entries during a big campaign.
        self._users: dict[str, Counter[str]] = defaultdict(Counter)
        # Total traffic in the window, stored as per-second buckets [second, count] so
        # memory stays at most `window_seconds` entries no matter how busy it gets.
        self._traffic: deque[list[int]] = deque()
        self._traffic_total = 0

    def _count_traffic(self, now: float) -> None:
        sec = int(now)
        if self._traffic and self._traffic[-1][0] == sec:
            self._traffic[-1][1] += 1
        else:
            self._traffic.append([sec, 1])
        self._traffic_total += 1
        while self._traffic and self._traffic[0][0] <= now - self.window:  # slide the window
            self._traffic_total -= self._traffic.popleft()[1]

    def evaluate(self, post: Post) -> RuleHit | None:
        now = post.created_at.timestamp()
        self._count_traffic(now)  # every post counts toward total traffic, even short ones
        # Strip links before comparing, since spammers often vary only the URL.
        norm = normalize(URL_RE.sub("", post.text))
        if len(norm) < 15:  # very short texts ("lol", "nice") are naturally repeated by everyone
            return None
        # Hash the text so the state holds a fixed-size key instead of the full string.
        key = hashlib.sha1(norm.encode()).hexdigest()
        q, users = self._seen[key], self._users[key]
        q.append((now, post.user_id))
        users[post.user_id] += 1
        # Slide the window, keeping the per-user counts in step with the deque.
        while q and q[0][0] <= now - self.window:
            _, old_user = q.popleft()
            users[old_user] -= 1
            if users[old_user] == 0:
                del users[old_user]
        share = len(q) / max(self._traffic_total, 1)
        if len(users) >= self.min_users and share >= self.min_share:
            return RuleHit(self.rule_id, self.category, self.severity,
                           f"same text from {len(users)} users ({share:.1%} of traffic)")
        return None

    def evict_idle(self, now: datetime) -> int:
        """Forget texts not seen inside the window (same memory-bounding idea as RateLimitRule)."""
        cutoff = now.timestamp() - self.window
        idle = [k for k, q in self._seen.items() if not q or q[-1][0] <= cutoff]
        for k in idle:
            del self._seen[k]
            self._users.pop(k, None)
        return len(idle)


# Maps the `type:` field in rules.yaml to the class that implements it.
# Adding a new rule type = write a class with evaluate() and register it here.
_RULE_TYPES = {
    "keyword": KeywordRule,
    "regex": RegexRule,
    "link_spam": LinkSpamRule,
    "new_account_link": NewAccountLinkRule,
    "rate_limit": RateLimitRule,
    "duplicate": DuplicateContentRule,
}


@dataclass
class Thresholds:
    """Score cut-offs that turn a 0..1 score into an Action."""

    block: float = 0.9
    review: float = 0.6

    def __post_init__(self) -> None:
        # Validate at load time: a typo in the YAML should stop the worker from
        # starting, not silently block everything in production.
        if not 0 <= self.review <= self.block <= 1:
            raise ValueError("thresholds must satisfy 0 <= review <= block <= 1")


class RuleEngine:
    """Holds the compiled rules and runs all of them against each post."""

    def __init__(self, rules: list[Rule], thresholds: Thresholds):
        # Rule ids show up in stored decisions and dashboards, so they must be unique.
        ids = [r.rule_id for r in rules]
        if len(ids) != len(set(ids)):
            raise ValueError("rule ids must be unique")
        self.rules = rules
        self.thresholds = thresholds

    @classmethod
    def from_dict(cls, cfg: dict) -> RuleEngine:
        """Build an engine from an already-parsed config dict (handy in tests)."""
        rules: list[Rule] = []
        for spec in cfg.get("rules", []):
            spec = dict(spec)  # copy so we don't mutate the caller's config
            kind = spec.pop("type")
            if kind not in _RULE_TYPES:
                raise ValueError(f"unknown rule type {kind!r}")
            rule_id = spec.pop("id")
            # The remaining YAML keys (category, severity, terms, ...) become constructor arguments.
            rules.append(_RULE_TYPES[kind](rule_id=rule_id, **spec))
        return cls(rules, Thresholds(**cfg.get("thresholds", {})))

    @classmethod
    def from_yaml(cls, path: str | Path) -> RuleEngine:
        # safe_load never executes arbitrary Python tags embedded in YAML.
        return cls.from_dict(yaml.safe_load(Path(path).read_text()))

    def evaluate(self, post: Post) -> list[RuleHit]:
        """Run every rule. We don't stop at the first hit: stateful rules must see
        every post to keep their windows accurate, and all hits are useful context
        for human reviewers."""
        hits = []
        for rule in self.rules:
            hit = rule.evaluate(post)
            if hit:
                hits.append(hit)
        return hits

    def evict_idle(self, now: datetime) -> None:
        """Bound memory held by stateful rules; the worker calls this about once a minute."""
        for r in self.rules:
            evict = getattr(r, "evict_idle", None)  # only stateful rules have this method
            if evict:
                evict(now)
