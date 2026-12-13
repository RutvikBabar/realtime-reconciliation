"""Thin DB-API wrapper over SQLite (dev/tests) and PostgreSQL (production) for OLTP state.

SQL is written with ``?`` placeholders and translated for psycopg. The production schema lives in
``migrations/postgres``; ``SQLITE_SCHEMA`` mirrors it closely enough for tests (no enums/triggers).
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS adapter_checkpoint (
  source_id TEXT NOT NULL, ckpt_key TEXT NOT NULL, ckpt_value TEXT NOT NULL,
  updated_seq INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (source_id, ckpt_key));
CREATE TABLE IF NOT EXISTS processed_file (
  source_id TEXT NOT NULL, sha256 TEXT NOT NULL, file_name TEXT NOT NULL, raw_ref TEXT NOT NULL,
  record_count INTEGER NOT NULL, PRIMARY KEY (source_id, sha256));
CREATE TABLE IF NOT EXISTS break_case (
  break_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, mode TEXT NOT NULL, break_type TEXT NOT NULL,
  pair_id TEXT, state TEXT NOT NULL, severity TEXT NOT NULL, figi TEXT, canonical_account_id TEXT,
  trade_date TEXT, notional TEXT, detected_event_ts INTEGER NOT NULL, resolved_event_ts INTEGER,
  resolution TEXT, assignee TEXT, incident_id TEXT, payload TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 1);
CREATE INDEX IF NOT EXISTS ix_break_corr ON break_case (figi, canonical_account_id, trade_date);
CREATE TABLE IF NOT EXISTS break_audit (
  audit_id INTEGER PRIMARY KEY AUTOINCREMENT, break_id TEXT NOT NULL, from_state TEXT, to_state TEXT NOT NULL,
  actor TEXT NOT NULL, reason TEXT, event_ts INTEGER NOT NULL, source_event_id TEXT,
  UNIQUE (break_id, to_state, source_event_id));
CREATE TABLE IF NOT EXISTS break_incident (
  incident_id TEXT PRIMARY KEY, root_cause TEXT NOT NULL, figi TEXT, canonical_account_id TEXT,
  trade_date TEXT, qty TEXT, state TEXT NOT NULL, created_event_ts INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS approval_request (
  request_id TEXT PRIMARY KEY, kind TEXT NOT NULL, target_id TEXT NOT NULL, payload TEXT NOT NULL,
  requested_by TEXT NOT NULL, approved_by TEXT, state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS timing_carry (
  run_id TEXT NOT NULL, snapshot_source TEXT NOT NULL, exec_key TEXT NOT NULL, first_cycle TEXT NOT NULL,
  payload TEXT NOT NULL, PRIMARY KEY (run_id, snapshot_source, exec_key));
CREATE TABLE IF NOT EXISTS processed_event (
  consumer TEXT NOT NULL, idem_key TEXT NOT NULL, PRIMARY KEY (consumer, idem_key));
"""


class Database:
    def __init__(self, url: str = "sqlite://:memory:") -> None:
        self.url = url
        self._lock = threading.RLock()
        if url.startswith("sqlite://"):
            path = url.removeprefix("sqlite://") or ":memory:"
            self.dialect = "sqlite"
            self._conn: Any = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.executescript(SQLITE_SCHEMA)
        elif url.startswith(("postgres://", "postgresql://")):  # pragma: no cover - infra
            import psycopg  # type: ignore[import-not-found]

            self.dialect = "postgres"
            self._conn = psycopg.connect(url, autocommit=True)
        else:
            raise ValueError(f"unsupported database url {url!r}")
        self._tx_depth = 0

    def _sql(self, sql: str) -> str:
        return sql.replace("?", "%s") if self.dialect == "postgres" else sql

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        with self._lock:
            cur = self._conn.execute(self._sql(sql), tuple(params))
            return cur.rowcount

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        with self._lock:
            cur = self._conn.execute(self._sql(sql), tuple(params))
            cols = [c[0] for c in cur.description or []]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        rows = self.query(sql, params)
        return rows[0] if rows else None

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """ACID unit of work. Nested calls join the outer transaction."""
        with self._lock:
            outer = self._tx_depth == 0
            if outer:
                self._conn.execute("BEGIN")
            self._tx_depth += 1
            try:
                yield
            except BaseException:
                self._tx_depth -= 1
                if outer:
                    self._conn.execute("ROLLBACK")
                raise
            self._tx_depth -= 1
            if outer:
                self._conn.execute("COMMIT")

    # ---- checkpoints -------------------------------------------------------------------------
    def get_checkpoint(self, source_id: str, key: str) -> str | None:
        row = self.one("SELECT ckpt_value FROM adapter_checkpoint WHERE source_id=? AND ckpt_key=?", (source_id, key))
        return None if row is None else row["ckpt_value"]

    def set_checkpoint(self, source_id: str, key: str, value: str) -> None:
        self.execute(
            "INSERT INTO adapter_checkpoint (source_id, ckpt_key, ckpt_value) VALUES (?,?,?) "
            "ON CONFLICT (source_id, ckpt_key) DO UPDATE SET ckpt_value=excluded.ckpt_value, "
            "updated_seq=adapter_checkpoint.updated_seq+1",
            (source_id, key, value),
        )

    def mark_processed(self, consumer: str, idem_key: str) -> bool:
        """True the first time a key is seen (idempotency guard for side-effecting consumers)."""
        return self.execute(
            "INSERT INTO processed_event (consumer, idem_key) VALUES (?,?) ON CONFLICT DO NOTHING",
            (consumer, idem_key),
        ) == 1
