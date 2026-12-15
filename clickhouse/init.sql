CREATE DATABASE IF NOT EXISTS moderation;

-- One row per moderation decision. The worker gives at-least-once delivery
-- (offsets are committed only after the insert succeeds), so a crash can
-- replay a batch. ReplacingMergeTree keyed on event_id collapses those
-- replays; queries that need exact counts use FINAL.
CREATE TABLE IF NOT EXISTS moderation.decisions
(
    event_id      String,
    user_id       String,
    text          String,
    region        LowCardinality(String),
    created_at    DateTime64(3, 'UTC'),
    decided_at    DateTime64(3, 'UTC'),
    action        LowCardinality(String),
    score         Float32,
    ml_score      Float32,
    rule_ids      Array(LowCardinality(String)),
    categories    Array(LowCardinality(String)),
    model_version LowCardinality(String),
    latency_ms    Float32
)
ENGINE = ReplacingMergeTree(decided_at)
PARTITION BY toYYYYMMDD(created_at)
ORDER BY event_id
TTL toDateTime(created_at) + INTERVAL 30 DAY;

-- Pre-aggregated per-minute counts for dashboards. A materialized view runs
-- on every insert into `decisions` and adds the batch's counts here, so the
-- dashboard reads a few hundred rows instead of scanning millions.
-- SummingMergeTree adds up rows with the same (minute, action) in the background.
-- (Counts can include the rare replayed batch; use the raw table with FINAL
-- when exact numbers matter.)
CREATE TABLE IF NOT EXISTS moderation.decisions_per_minute
(
    minute         DateTime('UTC'),
    action         LowCardinality(String),
    posts          UInt64,
    sum_latency_ms Float64
)
ENGINE = SummingMergeTree
ORDER BY (minute, action);

CREATE MATERIALIZED VIEW IF NOT EXISTS moderation.decisions_per_minute_mv
TO moderation.decisions_per_minute AS
SELECT
    toStartOfMinute(decided_at) AS minute,
    action,
    count() AS posts,
    sum(latency_ms) AS sum_latency_ms
FROM moderation.decisions
GROUP BY minute, action;

-- Human moderator outcomes for posts sent to the review queue. Joined with
-- decisions to measure how often automation agrees with people.
CREATE TABLE IF NOT EXISTS moderation.review_actions
(
    event_id    String,
    moderator   LowCardinality(String),
    outcome     LowCardinality(String),  -- 'remove' or 'restore'
    reviewed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(reviewed_at)
ORDER BY event_id;
