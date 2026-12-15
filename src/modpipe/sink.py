"""Where decisions go. The worker depends on the small `DecisionSink` interface so
tests can swap ClickHouse for an in-memory list."""

from __future__ import annotations

from typing import Protocol

from .models import Verdict

# Column order for inserts. Must match names in clickhouse/init.sql.
COLUMNS = ["event_id", "user_id", "text", "region", "created_at", "decided_at", "action", "score",
           "ml_score", "rule_ids", "categories", "model_version", "latency_ms"]


class DecisionSink(Protocol):
    def write(self, verdicts: list[Verdict]) -> None: ...


class MemorySink:
    """Keeps rows in a list. Used by unit tests instead of a real database."""

    def __init__(self) -> None:
        self.rows: list[dict] = []

    def write(self, verdicts: list[Verdict]) -> None:
        self.rows.extend(v.to_row() for v in verdicts)


class ClickHouseSink:
    """Bulk-inserts decisions into ClickHouse over its HTTP interface (port 8123)."""

    def __init__(self, host: str, port: int, user: str, password: str, table: str = "moderation.decisions"):
        import clickhouse_connect  # imported here so tests don't need the package's server deps

        self.client = clickhouse_connect.get_client(host=host, port=port, username=user, password=password)
        self.table = table

    def write(self, verdicts: list[Verdict]) -> None:
        if not verdicts:
            return
        # ClickHouse is a column store optimized for large batched inserts; inserting
        # row by row would create many tiny "parts" and slow the server down.
        rows = [[r[c] for c in COLUMNS] for r in (v.to_row() for v in verdicts)]
        self.client.insert(self.table, rows, column_names=COLUMNS)
