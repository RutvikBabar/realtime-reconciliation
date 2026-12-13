"""Snapshot scheduler: reacts to FILE_CUTOFF control markers (intraday cycles + the final pause-window cycle)."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date
from typing import Any

from recon.analytics import MemoryAnalytics
from recon.breaks.events import BreakEvent
from recon.bus import BREAKS, CONTROL, Bus
from recon.config import MatchConfig
from recon.dates import TradingCalendar, derive_dates
from recon.db import Database
from recon.snapshot.reconciler import CycleReport, SnapshotReconciler
from recon.timeutil import NS_PER_HOUR, to_datetime


class SnapshotService:
    def __init__(self, bus: Bus, db: Database, analytics: MemoryAnalytics, match_cfg: MatchConfig,
                 cal: TradingCalendar, *, watermark: Callable[[str], int | None],
                 final_cycles: tuple[str, ...] = ("c07",)) -> None:
        self.bus = bus
        self.db = db
        self.analytics = analytics
        self.cal = cal
        self.final_cycles = final_cycles
        self.reports: list[CycleReport] = []
        # pair_id -> (stream source, file source) for every pair whose right side is a file source
        self.pairs = {p.pair_id: (p.left_sources[0], p.right_sources[0], p.grace_period)
                      for p in match_cfg.pairs if len(p.left_sources) == 1 and len(p.right_sources) == 1}
        self.watermark = watermark
        self._offsets: dict[int, int] = {}
        self.pending: list[dict[str, Any]] = []

    def poll(self) -> int:
        """Collect FILE_CUTOFF markers; evaluate each once the stream side has provably caught up.

        Intraday cycle: stream watermark >= cutoff. Final (pause-window) cycle: stream watermark >=
        cutoff + grace, so near-cutoff fills have had their streaming grace and can be accounted.
        """
        for p in range(self.bus.partitions(CONTROL)):
            recs = self.bus.consume(CONTROL, p, self._offsets.get(p, 0), 10_000)
            for r in recs:
                msg = json.loads(r.value)
                if msg.get("type") == "FILE_CUTOFF":
                    self.pending.append(msg)
            if recs:
                self._offsets[p] = recs[-1].offset + 1
        n = 0
        still = []
        for msg in self.pending:
            if self._ready(msg):
                self._on_cutoff(msg)
                n += 1
            else:
                still.append(msg)
        self.pending = still
        return n

    def _ready(self, msg: dict[str, Any]) -> bool:
        cutoff = int(msg["cutoff_ts_utc"])
        final = msg.get("cycle") in self.final_cycles
        for _, (stream_src, fsrc, grace) in self.pairs.items():
            if fsrc != msg["source_id"]:
                continue
            wm = self.watermark(stream_src)
            # strict: streaming expiry fires only when the pair watermark is strictly past the deadline
            if wm is None or wm <= cutoff + (grace if final else -1):
                return False
        return True

    def _on_cutoff(self, msg: dict[str, Any]) -> None:
        file_source = msg["source_id"]
        cutoff = int(msg["cutoff_ts_utc"])
        td: date = derive_dates(cutoff - 1, self.cal).trade_date  # the session the cutoff closes
        run_id = msg["run_id"]
        rows = [r for r in self.analytics.rows("canonical_execution") if r["run_id"] == run_id]
        raw = [r for r in self.analytics.rows("raw_index") if r["run_id"] == run_id]
        open_legs = _open_legs(self.analytics.rows("break_event"), run_id)
        for pair_id, (stream_src, fsrc, grace) in self.pairs.items():
            if fsrc != file_source:
                continue
            stream_rows = [r for r in rows if r["source_id"] == stream_src]
            file_rows = [r for r in rows if r["source_id"] == fsrc]
            mode = next((r["mode"] for r in file_rows), "LIVE")
            rec = SnapshotReconciler(self.db, buffer_ns=grace, emit=self._emit)
            rep = rec.reconcile_cycle(
                run_id=run_id, mode=mode, pair_id=pair_id, stream_source=stream_src, file_source=fsrc,
                cycle=msg.get("cycle") or "?", trade_date=td, cutoff_ts_utc=cutoff, stream_rows=stream_rows,
                file_rows=file_rows, stream_raw_ids={r["exec_id"] for r in raw if r["source_id"] == stream_src},
                open_stream_break_legs=open_legs, final=msg.get("cycle") in self.final_cycles)
            self.reports.append(rep)
            self.analytics.insert("snapshot_diff", {"run_id": run_id, **rep.as_dict()})
        self.analytics.flush()

    def _emit(self, be: BreakEvent) -> None:
        self.bus.produce(BREAKS, be.break_id, be.to_json().encode())


def _open_legs(break_rows: list[dict[str, Any]], run_id: str) -> set[tuple[str, str]]:
    state: dict[str, dict[str, Any]] = {}
    for r in break_rows:
        if r["run_id"] != run_id:
            continue
        if r["kind"] == "RAISED":
            state[r["break_id"]] = r
        else:
            state.pop(r["break_id"], None)
    return {(leg[0], leg[1]) for r in state.values() for leg in (r.get("legs") or [])}


def local_label(ts: int) -> str:  # pragma: no cover - display helper
    return to_datetime(ts).strftime("%H:%M") + f" (+{ts // NS_PER_HOUR})"
