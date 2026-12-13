"""Append-only analytical store (ClickHouse in production; in-memory for tests/demo).

Rules (plan §9.2, K-25/K-26):
* never row-by-row inserts: rows are buffered and flushed every ``flush_rows`` rows or on ``flush()``
  (the pipeline calls flush on each event-time second / at the end of a poll);
* never trust ReplacingMergeTree merges: readers deduplicate with argMax(record_version) at query time.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from typing import Any, Protocol

TABLES = (
    "raw_index", "canonical_execution", "match_result", "break_event", "source_health", "metrics_recon",
    "snapshot_diff",
)


class AnalyticsSink(Protocol):
    def insert(self, table: str, row: dict[str, Any]) -> None: ...
    def flush(self) -> None: ...
    def rows(self, table: str) -> list[dict[str, Any]]: ...


class MemoryAnalytics:
    def __init__(self, flush_rows: int = 5_000) -> None:
        self.flush_rows = flush_rows
        self._buf: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._tables: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.flushes = 0

    def insert(self, table: str, row: dict[str, Any]) -> None:
        if table not in TABLES:
            raise KeyError(table)
        buf = self._buf[table]
        buf.append(row)
        if len(buf) >= self.flush_rows:
            self._flush_table(table)

    def _flush_table(self, table: str) -> None:
        if self._buf[table]:
            self._tables[table].extend(self._buf[table])
            self._buf[table] = []
            self.flushes += 1

    def flush(self) -> None:
        for t in list(self._buf):
            self._flush_table(t)

    def rows(self, table: str) -> list[dict[str, Any]]:
        return list(self._tables[table])

    def latest_executions(self, run_id: str) -> list[dict[str, Any]]:
        """Query-time dedup: argMax(row, record_version) GROUP BY (run_id, source_id, exec_id)."""
        best: dict[tuple[str, str], dict[str, Any]] = {}
        for r in self._tables["canonical_execution"]:
            if r["run_id"] != run_id:
                continue
            k = (r["source_id"], r["exec_id"])
            if k not in best or r["record_version"] > best[k]["record_version"]:
                best[k] = r
        return [r for r in best.values() if r["action"] not in ("CANCEL", "BUST")]


class ClickHouseAnalytics:  # pragma: no cover - requires docker compose (pytest -m infra)
    def __init__(self, url: str, database: str = "recon", flush_rows: int = 5_000) -> None:
        import clickhouse_connect  # type: ignore[import-not-found]

        self.client = clickhouse_connect.get_client(dsn=url, database=database)
        self.flush_rows = flush_rows
        self._buf: dict[str, list[dict[str, Any]]] = defaultdict(list)

    def insert(self, table: str, row: dict[str, Any]) -> None:
        self._buf[table].append(row)
        if len(self._buf[table]) >= self.flush_rows:
            self._flush_table(table)

    def _flush_table(self, table: str) -> None:
        rows = self._buf.pop(table, [])
        if rows:
            cols = sorted(rows[0])
            self.client.insert(table, [[r.get(c) for c in cols] for r in rows], column_names=cols)

    def flush(self) -> None:
        for t in list(self._buf):
            self._flush_table(t)

    def rows(self, table: str) -> list[dict[str, Any]]:
        res = self.client.query(f"SELECT * FROM {table}")
        return [dict(zip(res.column_names, r, strict=True)) for r in res.result_rows]

    def latest_executions(self, run_id: str) -> Iterable[dict[str, Any]]:
        res = self.client.query("SELECT * FROM v_canonical_execution_latest WHERE run_id = {r:String}",
                                parameters={"r": run_id})
        return [dict(zip(res.column_names, r, strict=True)) for r in res.result_rows]
