# Real-time content moderation pipeline

A streaming Trust & Safety system that moderates user posts as they're published. Posts flow through **Kafka**, a horizontally scalable **Python worker** applies a **configurable rule engine** and an **ML toxicity classifier**, every decision lands in **ClickHouse**, and a **moderation dashboard** shows live metrics, Kafka consumer lag and a human review queue. Every post is traced end to end with **OpenTelemetry**.

![Moderation dashboard](docs/dashboard.png)

**Highlights**

- Kept up with **~4,000 posts/s on 2 workers**, with **p95 end-to-end latency of about 200 ms** (post created to decision stored) on a laptop-sized Docker setup. See [Performance](#performance).
- **At-least-once processing with idempotent storage.** Offsets are committed only after a batch is stored, and ClickHouse deduplicates replays, so a crashed worker loses nothing and double-counts nothing.
- **Policy as config.** Rules (keywords, regex, link spam, new-account links, per-user rate limits, copy-paste campaign detection) live in [`config/rules.yaml`](config/rules.yaml). Changing them needs no code change.
- **Explainable decisions.** Each decision stores which rules fired, the model score and the model version, which is what reviewers, appeals and audits need.
- **Dead-letter queue.** Malformed events go to `posts.dlq` with the error and source offset, instead of crashing the worker or blocking a partition.
- **31 unit tests plus an end-to-end test** that runs against the real Docker stack in CI.

## Architecture

```mermaid
flowchart LR
    subgraph Ingest
        P[Producer<br/>simulated users, bots,<br/>copy-paste campaigns]
    end
    subgraph Kafka
        T1[(posts<br/>6 partitions,<br/>keyed by user_id)]
        T2[(moderation.decisions)]
        T3[(posts.dlq)]
    end
    subgraph "Worker group (scale to 6)"
        W1[Worker 1]
        W2[Worker 2]
    end
    subgraph "Each worker"
        direction TB
        R[Rule engine<br/>stateless + sliding-window rules]
        M[Toxicity model<br/>TF-IDF char n-grams + LogReg]
        D[Decision<br/>allow / review / block]
        R --> D
        M --> D
    end
    CH[(ClickHouse<br/>decisions, per-minute rollup,<br/>review_actions)]
    UI[Dashboard<br/>FastAPI]
    J[Jaeger<br/>OpenTelemetry traces]

    P -- traceparent header --> T1
    T1 --> W1 & W2
    W1 & W2 -- all decisions --> CH
    W1 & W2 -- flagged only --> T2
    W1 & W2 -- bad payloads --> T3
    UI -- metrics, queue --> CH
    UI -- moderator actions --> CH
    UI -. consumer lag .-> T1
    P & W1 & W2 -. spans .-> J
```

### How a post moves through the system

1. **Produce.** The producer sends each post to the `posts` topic with `user_id` as the key, and puts a W3C `traceparent` header on the message.
2. **Consume in micro-batches.** Each worker pulls up to 200 messages or waits at most 100 ms, whichever comes first. Bigger batches give more throughput, and the short timeout keeps latency low.
3. **Decide.** The ML model scores the whole batch in one call, because vectorized inference is far cheaper than one call per post. Rules then run post by post, in partition order. The final score is the strongest signal: `max(model probability, rule severities)`. Thresholds in the YAML map it to an action:
   - `>= 0.90` is **block** (removed automatically)
   - `>= 0.60` is **review** (sent to the human queue)
   - anything lower is **allow**
4. **Store.** All decisions, including allows, are written to ClickHouse in one bulk insert per batch. A materialized view keeps per-minute counts for cheap dashboard queries.
5. **Publish.** Flagged decisions go to `moderation.decisions` for downstream consumers, such as a takedown service or user notifications.
6. **Commit.** Kafka offsets are committed only after steps 4 and 5 succeed.

### Design decisions

| Decision | Why |
|---|---|
| Key Kafka messages by `user_id` | All of a user's posts go to one partition, so one worker sees them in order. Per-user rate limiting can then live in that worker's memory with no shared store. |
| Manual offset commits after the write | Gives at-least-once delivery. Auto-commit could mark a batch done before it was stored, and a crash would lose it. |
| `ReplacingMergeTree` ordered by `event_id` | Batches replayed after a crash collapse to a single row, so the end result is effectively exactly-once. Dashboards use `FINAL` where exact numbers matter. |
| Event time for windows | Rate limits use `created_at`, not the wall clock, so replaying old data gives the same answers as live processing. |
| Copy-paste rule uses distinct users **and** share of traffic | A fixed count alone flagged common phrases once traffic grew (I found this in load testing). A campaign stands out because one text takes an unusually large share of all posts, and that share doesn't depend on volume. |
| Char n-gram TF-IDF + logistic regression | Under 1 ms per post, easy to retrain, and resistant to misspellings like `id1ot`. The model is one signal behind a stable interface, so a transformer could replace it later. |
| Trace context in Kafka headers | Each post gets one trace from producer to decision. The batch span links to every message's trace, following the OpenTelemetry convention for batch consumers. |
| ClickHouse for decisions | A columnar database built for fast aggregations over billions of events: counts by category, latency percentiles, top offenders. |

## Run it

You need Docker with Compose v2.

```bash
docker compose up --build
```

| What | Where |
|---|---|
| Moderation dashboard | http://localhost:8000 |
| Jaeger traces | http://localhost:16686 (pick service `moderation-worker`, operation `post.decision`) |
| ClickHouse HTTP | http://localhost:8123 (user `modpipe`, password `modpipe`) |
| Kafka (from your machine) | `localhost:9092` |

Useful variations:

```bash
PRODUCER_RATE=500 docker compose up              # more traffic
docker compose up --scale worker=4               # more workers (up to 6, the partition count)
docker compose --profile grafana up              # also start Grafana on :3000 with a provisioned dashboard
docker compose run --rm producer python -m modpipe.producer --rate 4000 --duration 60   # load test
```

Query the data directly:

```bash
docker compose exec clickhouse clickhouse-client --user modpipe --password modpipe -q "
  SELECT arrayJoin(rule_ids) AS rule, count() FROM moderation.decisions GROUP BY rule ORDER BY 2 DESC"
```

### Traces

![Jaeger trace](docs/jaeger-trace.png)

## Tests

```bash
pip install -e ".[dev]"
pytest                         # 31 unit tests, under 1 second, no Docker needed
docker compose up -d --build
pytest -m integration          # sends real posts through Kafka and checks the rows in ClickHouse
```

The unit tests cover each rule type, including sliding windows, leetspeak, memory eviction and bad config, plus:

- the model's accuracy on **sentence templates it never saw in training**
- the worker's batch logic with fake Kafka messages: thresholds, publishing and the dead-letter queue
- the simulator and the dashboard API

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs lint and unit tests, then starts the whole stack and runs the integration test.

## Performance

These numbers come from Docker on a small cloud VM. They're meant to show the design works, not to serve as a rigorous benchmark.

| Setting | Result |
|---|---|
| Load | 4,000 posts/s for 60 s (240k posts), 2 workers, 6 partitions |
| Worker throughput | ~2,000 posts/s each, ~4,000 combined; consumer lag stayed near 0 |
| End-to-end latency | p50 94 ms, p95 221 ms, p99 315 ms |
| Model and rules time per post | ~1 ms at p95 |

## Project layout

```
src/modpipe/
  models.py       Post / Verdict / Action types and (de)serialization
  rules.py        rule engine: keyword, regex, link spam, new-account link, rate limit, duplicates
  classifier.py   toxicity model: train, evaluate, save/load (python -m modpipe.classifier)
  moderator.py    combines rules + model into a decision (no I/O, easy to test)
  worker.py       Kafka consume -> decide -> ClickHouse + Kafka publish -> commit
  producer.py     traffic simulator (normal users, toxic users, bots, campaigns, junk)
  sink.py         ClickHouse writer (and an in-memory one for tests)
  tracing.py      OpenTelemetry setup + Kafka header propagation
  dashboard/      FastAPI app + single-page dashboard
config/rules.yaml moderation policy
clickhouse/       schema: decisions, per-minute rollup, review_actions
grafana/          optional Grafana data source + dashboard
tests/            unit + integration tests
```

## Limitations and next steps

These are honest gaps, each a good next step:

- **Training data is synthetic.** The model trains on generated sentences, so its accuracy numbers only show that the pipeline works, not how it would perform on real content. Train on a real labeled dataset with `python -m modpipe.classifier --csv train.csv`. The Jigsaw Toxic Comment dataset has the `comment_text` and `toxic` columns this expects.
- **Cross-user state is per worker.** Rate limits are exact because of user-keyed partitioning. Campaign detection, though, sees only each worker's share of traffic. That still works because it uses traffic *share*, but a production system would keep this state in a shared store (Redis) or move it to Flink keyed state with checkpoints.
- **Exact duplicates only.** Campaigns that vary their wording would need near-duplicate detection, such as MinHash/LSH or embeddings.
- **Static policy.** The rules load at startup. Hot reload, or a rules service, would let policy changes apply without a restart.
- **The review queue isn't a full workflow.** There's no assignment, SLA or appeals flow. Reviewer outcomes are stored, though, and the dashboard reports how often moderators agree with the automated decisions, which is the start of a feedback loop for tuning thresholds and retraining.
- **The Grafana profile** needs internet access on first start to install the ClickHouse plugin.
