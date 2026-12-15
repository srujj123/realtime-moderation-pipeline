"""Combines rule hits and the ML score into one decision per post.

This module has no Kafka or ClickHouse dependencies on purpose: all of the
decision logic can be unit-tested in milliseconds, with no infrastructure.
"""

from __future__ import annotations

import time

from opentelemetry import trace

from .classifier import ToxicityModel
from .models import Action, Post, RuleHit, Verdict
from .rules import RuleEngine

# A tracer creates spans (timed steps) that show up in Jaeger.
tracer = trace.get_tracer("modpipe.moderator")


class Moderator:
    def __init__(self, engine: RuleEngine, model: ToxicityModel | None):
        self.engine = engine
        self.model = model  # None = rules-only mode (useful if the model fails to load)

    def decide(self, score: float) -> Action:
        """Map a 0..1 score to an action using the thresholds from rules.yaml."""
        t = self.engine.thresholds
        if score >= t.block:
            return Action.BLOCK
        if score >= t.review:
            return Action.REVIEW
        return Action.ALLOW

    def moderate_batch(self, posts: list[Post]) -> list[Verdict]:
        """Score a micro-batch of posts.

        ML inference runs once for the whole batch, because scikit-learn (like
        most ML libraries) is far faster on one big matrix than on many single
        rows. Rules then run post by post, in arrival order, so the stateful
        rules (rate limit, duplicates) see events in the same order Kafka
        delivered them.
        """
        start = time.perf_counter()

        # Step 1: batched ML scoring.
        with tracer.start_as_current_span("ml.score_batch") as span:
            span.set_attribute("batch.size", len(posts))
            ml_scores = self.model.score([p.text for p in posts]) if self.model else [0.0] * len(posts)

        # Step 2: rules, then combine.
        verdicts = []
        with tracer.start_as_current_span("rules.evaluate_batch"):
            for post, ml in zip(posts, ml_scores, strict=True):
                hits = self.engine.evaluate(post)
                # Record a high model score as a "hit" too, so reviewers and
                # dashboards see the model as one more explainable signal.
                if ml >= self.engine.thresholds.review:
                    hits.append(RuleHit("ml_toxicity", "toxicity", round(ml, 3), "classifier"))
                # Combine signals by taking the strongest one. Simple and easy to
                # explain to policy teams. (A weighted or learned combination is a
                # natural next step once there is labeled review data.)
                score = max([ml] + [h.severity for h in hits])
                verdicts.append(Verdict(post=post, action=self.decide(score), score=score, ml_score=ml,
                                        rule_hits=hits, model_version=self.model.version if self.model else "none"))

        # Average processing time per post in this batch, stored with each decision.
        per_post_ms = (time.perf_counter() - start) * 1000 / max(len(posts), 1)
        for v in verdicts:
            v.latency_ms = per_post_ms
        return verdicts
