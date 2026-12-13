"""Bi-temporal snapshot reconciler (plan §7.5).

Triggered by FILE_CUTOFF control markers (event-driven, deterministic -- no cron). For cycle N of a
file source with cutoff C on trade date D:

* stream population  = latest version of each stream-source execution with
                       derived_trade_date = D AND exec_ts_utc <= C   (argMax dedup; cancels dropped)
* file population    = every file-source execution received in cycles <= N (cumulative)

Three buckets after control totals:
1. stream-only with exec_ts in [C - buffer, C]   -> TIMING_DIFFERENCE, carried to N+1 (never paged)
2. stream-only older than that, or carried from N-1 and still absent -> MISSING_EXTERNAL
3. file-only -> MISSING_INTERNAL, or STREAM_DRIFT if the stream source's raw_index has it but the
   canonical stream does not (the streaming loop lost it, e.g. enrichment DLQ)

The snapshot is also the completeness check *of the streaming loop*: every MISSING_* it finds must
already be an open streaming break on the same leg ("accounted"). Anything unaccounted is raised as
STREAM_DRIFT. That is what "drift report accounts for 100% of discrepancies" means operationally.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Any

from recon.breaks.events import BreakEvent, Leg, break_id
from recon.db import Database


@dataclass
class ControlTotals:
    count: int = 0
    qty: Decimal = Decimal(0)
    notional: Decimal = Decimal(0)

    def add(self, row: dict[str, Any]) -> None:
        q, p = Decimal(row["qty"]), Decimal(row["price"])
        self.count += 1
        self.qty += q
        self.notional += q * p

    def as_dict(self) -> dict[str, str | int]:
        return {"count": self.count, "qty": format(self.qty, "f"), "notional": format(self.notional, "f")}


@dataclass
class CycleReport:
    pair_id: str
    cycle: str
    trade_date: str
    cutoff_ts_utc: int
    stream_totals: ControlTotals
    file_totals: ControlTotals
    matched: int = 0
    attribute_diffs: int = 0
    timing_difference: list[str] = field(default_factory=list)
    timing_resolved: list[str] = field(default_factory=list)
    missing_external: list[str] = field(default_factory=list)
    missing_internal: list[str] = field(default_factory=list)
    stream_drift: list[str] = field(default_factory=list)
    accounted: int = 0
    unaccounted: int = 0

    @property
    def discrepancies(self) -> int:
        return len(self.missing_external) + len(self.missing_internal) + len(self.stream_drift)

    def as_dict(self) -> dict[str, Any]:
        return {
            "pair_id": self.pair_id, "cycle": self.cycle, "trade_date": self.trade_date,
            "cutoff_ts_utc": self.cutoff_ts_utc, "stream_totals": self.stream_totals.as_dict(),
            "file_totals": self.file_totals.as_dict(), "matched": self.matched,
            "attribute_diffs": self.attribute_diffs, "timing_difference": len(self.timing_difference),
            "timing_resolved": len(self.timing_resolved), "missing_external": len(self.missing_external),
            "missing_internal": len(self.missing_internal), "stream_drift": len(self.stream_drift),
            "accounted": self.accounted, "unaccounted": self.unaccounted,
        }


def latest(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """argMax(row, record_version) GROUP BY exec_id; cancelled/busted executions drop out."""
    best: dict[str, dict[str, Any]] = {}
    for r in rows:
        cur = best.get(r["exec_id"])
        if cur is None or r["record_version"] > cur["record_version"]:
            best[r["exec_id"]] = r
    return {k: v for k, v in best.items() if v["action"] not in ("CANCEL", "BUST")}


class SnapshotReconciler:
    def __init__(self, db: Database, *, buffer_ns: int, emit: Callable[[BreakEvent], None]) -> None:
        self.db = db
        self.buffer_ns = buffer_ns
        self.emit = emit

    def reconcile_cycle(
        self,
        *,
        run_id: str,
        mode: str,
        pair_id: str,
        stream_source: str,
        file_source: str,
        cycle: str,
        trade_date: date,
        cutoff_ts_utc: int,
        stream_rows: Iterable[dict[str, Any]],
        file_rows: Iterable[dict[str, Any]],
        stream_raw_ids: set[str],
        open_stream_break_legs: set[tuple[str, str]],
        final: bool = False,
    ) -> CycleReport:
        td = trade_date.isoformat()
        stream = {k: r for k, r in latest(stream_rows).items()
                  if r["derived_trade_date"] == td and r["exec_ts_utc"] <= cutoff_ts_utc}
        file_ = {k: r for k, r in latest(file_rows).items() if r["derived_trade_date"] == td}
        rep = CycleReport(pair_id, cycle, td, cutoff_ts_utc, ControlTotals(), ControlTotals())
        for r in stream.values():
            rep.stream_totals.add(r)
        for r in file_.values():
            rep.file_totals.add(r)

        carried = {row["exec_key"]: json.loads(row["payload"]) for row in self.db.query(
            "SELECT exec_key, payload FROM timing_carry WHERE run_id=? AND snapshot_source=?", (run_id, file_source))}
        scope = f"snapshot:{pair_id}"

        for k in sorted(stream.keys() & file_.keys()):
            rep.matched += 1
            s, f = stream[k], file_[k]
            if (s["qty"], s["price"], s["side"]) != (f["qty"], f["price"], f["side"]):
                rep.attribute_diffs += 1  # streaming matcher owns attribute breaks
            for ckey in (f"stream:{k}", f"file:{k}"):
                if ckey in carried:
                    rep.timing_resolved.append(k)
                    self._resolve_td(run_id, mode, scope, file_source, ckey, cutoff_ts_utc)

        for side, only, src, other_src in (("stream", stream.keys() - file_.keys(), stream_source, file_source),
                                           ("file", file_.keys() - stream.keys(), file_source, stream_source)):
            pop = stream if side == "stream" else file_
            for k in sorted(only):
                r = pop[k]
                # Symmetric near-cutoff rule: inside [C - buffer, C] neither the file cycle nor the
                # streaming grace has had time to settle -> TIMING_DIFFERENCE, re-checked next cycle.
                near_cutoff = r["exec_ts_utc"] >= cutoff_ts_utc - self.buffer_ns
                ckey = f"{side}:{k}"
                if near_cutoff and ckey not in carried and not final:
                    rep.timing_difference.append(k)
                    self.db.execute("INSERT INTO timing_carry (run_id, snapshot_source, exec_key, first_cycle, payload) "
                                    "VALUES (?,?,?,?,?) ON CONFLICT DO NOTHING",
                                    (run_id, file_source, ckey, cycle, json.dumps({"exec_ts_utc": r["exec_ts_utc"]})))
                    self.emit(BreakEvent("RAISED", break_id(run_id, scope, "TIMING_DIFFERENCE", ckey), "TIMING_DIFFERENCE",
                                         scope, run_id, mode, cutoff_ts_utc, figi=r["figi"],
                                         canonical_account_id=r["canonical_account_id"], trade_date=td, qty=r["qty"],
                                         legs=(Leg(src, k, r["record_version"], r["event_id"]),),
                                         details={"cycle": cycle, "only_in": side}))
                    continue
                if ckey in carried:
                    self._resolve_td(run_id, mode, scope, file_source, ckey, cutoff_ts_utc, "ESCALATED")
                if side == "file" and k in stream_raw_ids:
                    rep.stream_drift.append(k)
                    self._drift(run_id, mode, scope, (src, k), cutoff_ts_utc, r, td,
                                "present in stream raw_index but absent from canonical stream")
                    continue
                (rep.missing_external if side == "stream" else rep.missing_internal).append(k)
                self._account(rep, run_id, mode, scope, (src, k), open_stream_break_legs, cutoff_ts_utc, r, td)
        del other_src
        return rep

    def _account(self, rep: CycleReport, run_id: str, mode: str, scope: str, leg: tuple[str, str],
                 open_legs: set[tuple[str, str]], ts: int, r: dict[str, Any], td: str) -> None:
        if leg in open_legs:
            rep.accounted += 1
        else:
            rep.unaccounted += 1
            self._drift(run_id, mode, scope, leg, ts, r, td, "snapshot discrepancy with no open streaming break")

    def _drift(self, run_id: str, mode: str, scope: str, leg: tuple[str, str], ts: int, r: dict[str, Any], td: str,
               reason: str) -> None:
        self.emit(BreakEvent("RAISED", break_id(run_id, scope, "STREAM_DRIFT", *leg), "STREAM_DRIFT", scope, run_id,
                             mode, ts, figi=r.get("figi"), canonical_account_id=r.get("canonical_account_id"),
                             trade_date=td, qty=r.get("qty"),
                             legs=(Leg(leg[0], leg[1], r.get("record_version", 1), r.get("event_id", "")),),
                             details={"reason": reason}))

    def _resolve_td(self, run_id: str, mode: str, scope: str, file_source: str, k: str, ts: int,
                    resolution: str = "ARRIVED_NEXT_CYCLE") -> None:
        self.db.execute("DELETE FROM timing_carry WHERE run_id=? AND snapshot_source=? AND exec_key=?",
                        (run_id, file_source, k))
        self.emit(BreakEvent("RESOLVED", break_id(run_id, scope, "TIMING_DIFFERENCE", k), "TIMING_DIFFERENCE", scope,
                             run_id, mode, ts, resolution=resolution))
