"""Break Manager (plan §8): PostgreSQL-backed workflow, immutable audit, correlation, four-eyes.

* Consumes the ``breaks`` topic. Idempotent: each (break_id, kind, event_ts, resolution) is applied once.
* Mode gating (K-36): only ``LIVE`` breaks touch OLTP workflow state or fire alerts. ``SHADOW`` and
  ``REPLAY`` breaks are analytics-only (they already live in ClickHouse ``break_event``).
* State machine::

      DETECTED -> PENDING_GRACE -> OPEN -> ASSIGNED -> INVESTIGATING -> RESOLVED -> CLOSED
                         \\________________\\___________\\_____________/      |
                                                                     REOPENED <-+  (also from CLOSED)

* Every transition writes an immutable ``break_audit`` row (append-only; Postgres trigger forbids
  UPDATE/DELETE) carrying the *event time* that caused it and the actor.
* Manual resolution requires four-eyes approval: requester != approver.
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from recon.breaks.events import BreakEvent
from recon.bus import BREAKS, Bus
from recon.config import SeverityConfig, file_version
from recon.db import Database
from recon.ids import short_id
from recon.timeutil import NS_PER_HOUR, NS_PER_MIN, from_datetime

ET = ZoneInfo("America/New_York")

TRANSITIONS: dict[str, set[str]] = {
    "DETECTED": {"PENDING_GRACE", "OPEN", "RESOLVED"},
    "PENDING_GRACE": {"OPEN", "RESOLVED"},
    "OPEN": {"ASSIGNED", "RESOLVED"},
    "ASSIGNED": {"INVESTIGATING", "RESOLVED", "OPEN"},
    "INVESTIGATING": {"RESOLVED", "ASSIGNED"},
    "RESOLVED": {"CLOSED", "REOPENED"},
    "CLOSED": {"REOPENED"},
    "REOPENED": {"OPEN"},
}
ACTIVE = ("DETECTED", "PENDING_GRACE", "OPEN", "ASSIGNED", "INVESTIGATING", "REOPENED")


class TransitionError(ValueError):
    pass


class FourEyesError(PermissionError):
    pass


@dataclass(frozen=True)
class Alert:
    break_id: str
    break_type: str
    severity: str
    scope: str
    event_ts: int
    suppressed_by: str | None = None


@dataclass(frozen=True)
class CorrelationRule:
    root_cause: str
    all_of: tuple[tuple[str, str], ...] = ()
    none_of_scopes: tuple[str, ...] = ()
    scopes_all: tuple[str, ...] = ()
    types_any: tuple[str, ...] = ()
    standalone: bool = False

    def matches(self, members: set[tuple[str, str]]) -> bool:
        scopes = {s for s, _ in members}
        types = {t for _, t in members}
        return (all(m in members for m in self.all_of)
                and not (scopes & set(self.none_of_scopes))
                and set(self.scopes_all) <= scopes
                and (not self.types_any or bool(types & set(self.types_any))))


@dataclass(frozen=True)
class CorrelationConfig:
    version: str
    rules: tuple[CorrelationRule, ...]

    @classmethod
    def load(cls, path: str | Path) -> CorrelationConfig:
        path = Path(path)
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        rules = tuple(CorrelationRule(
            root_cause=r["root_cause"], all_of=tuple(tuple(x) for x in r.get("all_of", [])),  # type: ignore[misc]
            none_of_scopes=tuple(r.get("none_of_scopes", [])), scopes_all=tuple(r.get("scopes_all", [])),
            types_any=tuple(r.get("types_any", [])), standalone=bool(r.get("standalone", False)))
            for r in raw["rules"])
        return cls(f"{raw['version']}#{file_version(path)}", rules)

    def classify(self, members: set[tuple[str, str]]) -> str:
        return next((r.root_cause for r in self.rules if r.matches(members)), "UNCLASSIFIED")

    def standalone(self, member: tuple[str, str]) -> bool:
        return any(r.standalone and r.matches({member}) for r in self.rules)


class BreakManager:
    def __init__(self, db: Database, severities: SeverityConfig, correlation: CorrelationConfig, *,
                 account_root: Callable[[str], str] = lambda a: a,
                 alert_sink: Callable[[Alert], None] | None = None, offset_key: str = "break-manager") -> None:
        self.db = db
        self.sev = severities
        self.corr = correlation
        self._account_root = account_root
        self.alerts: list[Alert] = []
        self._sink = alert_sink
        self._offset_key = offset_key
        self.skipped_non_live = 0

    # ---- consumption --------------------------------------------------------------------------
    def poll(self, bus: Bus) -> int:
        n = 0
        for p in range(bus.partitions(BREAKS)):
            key = f"{self._offset_key}:p{p}"
            off = int(self.db.get_checkpoint("breaks", key) or 0)
            recs = bus.consume(BREAKS, p, off, 100_000)
            for r in recs:
                self.apply(BreakEvent.from_json(r.value))
                n += 1
            if recs:
                self.db.set_checkpoint("breaks", key, str(recs[-1].offset + 1))
        return n

    def apply(self, be: BreakEvent) -> None:
        if be.mode != "LIVE":
            self.skipped_non_live += 1
            return
        idem = f"{be.break_id}|{be.kind}|{be.event_ts}|{be.resolution}"
        with self.db.transaction():
            if not self.db.mark_processed("break-manager", idem):
                return
            if be.kind == "RAISED":
                self._raised(be)
            elif be.kind == "RESOLVED":
                self._resolved(be)

    def _raised(self, be: BreakEvent) -> None:
        row = self.db.one("SELECT state, break_type FROM break_case WHERE break_id=?", (be.break_id,))
        notional = Decimal(be.notional) if be.notional else None
        severity = self.sev.severity(be.break_type, notional)
        initial = "PENDING_GRACE" if be.break_type == "TIMING_DIFFERENCE" else "OPEN"
        if row is None:
            self.db.execute(
                "INSERT INTO break_case (break_id, run_id, mode, break_type, pair_id, state, severity, figi, "
                "canonical_account_id, trade_date, notional, detected_event_ts, payload) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (be.break_id, be.run_id, be.mode, be.break_type, be.scope, "DETECTED", severity, be.figi,
                 be.canonical_account_id, be.trade_date, be.notional, be.event_ts, be.to_json()))
            self._audit(be.break_id, None, "DETECTED", "system", "raised", be.event_ts, be.break_id + ":d")
            self._transition(be.break_id, initial, "system", "past grace", be.event_ts, src=be.break_id + ":o")
            suppressed = self._suppression(be)
            if suppressed is None:  # suppressed children stay linked to their SOURCE_LATE parent
                self._correlate(be)
            alert = Alert(be.break_id, be.break_type, severity, be.scope, be.event_ts, suppressed)
            if suppressed is None and be.break_type != "TIMING_DIFFERENCE":
                self.alerts.append(alert)
                if self._sink:
                    self._sink(alert)
        elif row["state"] in ("RESOLVED", "CLOSED"):
            self._transition(be.break_id, "REOPENED", "system", "re-raised", be.event_ts, src=f"{be.event_ts}:r")
            self._transition(be.break_id, "OPEN", "system", "re-raised", be.event_ts, src=f"{be.event_ts}:ro")
            self.db.execute("UPDATE break_case SET resolution=NULL, resolved_event_ts=NULL WHERE break_id=?", (be.break_id,))

    def _resolved(self, be: BreakEvent) -> None:
        row = self.db.one("SELECT state FROM break_case WHERE break_id=?", (be.break_id,))
        if row is None or row["state"] not in ACTIVE:
            return
        self._transition(be.break_id, "RESOLVED", "system", be.resolution or "auto", be.event_ts,
                         src=f"{be.event_ts}:{be.resolution}")
        self.db.execute("UPDATE break_case SET resolution=?, resolved_event_ts=? WHERE break_id=?",
                        (be.resolution, be.event_ts, be.break_id))
        if be.break_type == "SOURCE_LATE":
            # Release suppressed children: they are real breaks again once the source arrived.
            self.db.execute("UPDATE break_case SET incident_id=NULL WHERE incident_id=?", (f"sla:{be.break_id}",))

    # ---- state machine ------------------------------------------------------------------------
    def _transition(self, bid: str, to: str, actor: str, reason: str, event_ts: int, *, src: str | None = None) -> None:
        row = self.db.one("SELECT state, version FROM break_case WHERE break_id=?", (bid,))
        if row is None:
            raise KeyError(bid)
        frm = row["state"]
        if to not in TRANSITIONS.get(frm, set()):
            raise TransitionError(f"{bid}: {frm} -> {to} not allowed")
        n = self.db.execute("UPDATE break_case SET state=?, version=version+1 WHERE break_id=? AND version=?",
                            (to, bid, row["version"]))
        if n != 1:
            raise TransitionError(f"{bid}: concurrent modification")  # optimistic locking
        self._audit(bid, frm, to, actor, reason, event_ts, src)

    def _audit(self, bid: str, frm: str | None, to: str, actor: str, reason: str, event_ts: int, src: str | None) -> None:
        self.db.execute("INSERT INTO break_audit (break_id, from_state, to_state, actor, reason, event_ts, source_event_id) "
                        "VALUES (?,?,?,?,?,?,?)", (bid, frm, to, actor, reason, event_ts, src))

    # ---- correlation & suppression -----------------------------------------------------------
    def _suppression(self, be: BreakEvent) -> str | None:
        if not be.break_type.startswith("MISSING_"):
            return None
        late = self.db.query("SELECT break_id, pair_id FROM break_case WHERE break_type='SOURCE_LATE' AND state IN "
                             f"({','.join('?' * len(ACTIVE))})", ACTIVE)
        for row in late:
            if row["pair_id"] in be.scope.split("<->"):
                self.db.execute("UPDATE break_case SET incident_id=? WHERE break_id=?", (f"sla:{row['break_id']}", be.break_id))
                return row["break_id"]
        return None

    def _correlate(self, be: BreakEvent) -> None:
        if not be.figi or not be.trade_date or "<->" not in be.scope:
            return
        legs = {(l.source_id, l.exec_id) for l in be.legs}
        cands = self.db.query(
            "SELECT break_id, pair_id, break_type, canonical_account_id, payload, incident_id FROM break_case "
            "WHERE figi=? AND trade_date=? AND break_id<>? AND pair_id LIKE '%<->%'",
            (be.figi, be.trade_date, be.break_id))
        members = []
        for c in cands:
            other = BreakEvent.from_json(c["payload"])
            shared_leg = bool(legs & {(l.source_id, l.exec_id) for l in other.legs})
            same_key = other.qty == be.qty and self._root(other.canonical_account_id) == self._root(be.canonical_account_id)
            if shared_leg or same_key:
                members.append(c)
        if not members and not self.corr.standalone((be.scope, be.break_type)):
            return
        existing = next((m["incident_id"] for m in members if m["incident_id"] and not m["incident_id"].startswith("sla:")), None)
        inc = existing or short_id("inc", be.run_id, be.figi or "", be.trade_date or "", be.break_id)
        scope_types = {(m["pair_id"], m["break_type"]) for m in members} | {(be.scope, be.break_type)}
        root = self.corr.classify(scope_types)
        if existing is None:
            self.db.execute("INSERT INTO break_incident (incident_id, root_cause, figi, canonical_account_id, trade_date, qty, "
                            "state, created_event_ts) VALUES (?,?,?,?,?,?,?,?)",
                            (inc, root, be.figi, be.canonical_account_id, be.trade_date, be.qty, "OPEN", be.event_ts))
        else:
            self.db.execute("UPDATE break_incident SET root_cause=? WHERE incident_id=?", (root, inc))
        for bid in [be.break_id] + [m["break_id"] for m in members]:
            self.db.execute("UPDATE break_case SET incident_id=? WHERE break_id=?", (inc, bid))

    def _root(self, acct: str | None) -> str | None:
        # Sub-accounts (e.g. average-price sleeves) correlate with their omnibus parent.
        return None if acct is None else self._account_root(acct)

    # ---- human workflow -----------------------------------------------------------------------
    def assign(self, bid: str, user: str, event_ts: int) -> None:
        with self.db.transaction():
            self._transition(bid, "ASSIGNED", user, f"assigned to {user}", event_ts)
            self.db.execute("UPDATE break_case SET assignee=? WHERE break_id=?", (user, bid))

    def investigate(self, bid: str, user: str, event_ts: int) -> None:
        with self.db.transaction():
            self._transition(bid, "INVESTIGATING", user, "investigating", event_ts)

    def request_manual_resolution(self, bid: str, user: str, reason: str) -> str:
        rid = short_id("apr", bid, user, reason)
        self.db.execute("INSERT INTO approval_request (request_id, kind, target_id, payload, requested_by, state) "
                        "VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                        (rid, "MANUAL_RESOLVE", bid, json.dumps({"reason": reason}), user, "PENDING"))
        return rid

    def request_rule_change(self, target: str, user: str, change: dict[str, Any]) -> str:
        rid = short_id("apr", target, user, json.dumps(change, sort_keys=True))
        self.db.execute("INSERT INTO approval_request (request_id, kind, target_id, payload, requested_by, state) "
                        "VALUES (?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                        (rid, "RULE_CHANGE", target, json.dumps(change, sort_keys=True), user, "PENDING"))
        return rid

    def approve(self, request_id: str, approver: str, event_ts: int) -> None:
        with self.db.transaction():
            req = self.db.one("SELECT * FROM approval_request WHERE request_id=?", (request_id,))
            if req is None or req["state"] != "PENDING":
                raise KeyError(request_id)
            if req["requested_by"] == approver:
                raise FourEyesError("four-eyes: approver must differ from requester")
            self.db.execute("UPDATE approval_request SET state='APPROVED', approved_by=? WHERE request_id=?",
                            (approver, request_id))
            if req["kind"] == "MANUAL_RESOLVE":
                reason = json.loads(req["payload"])["reason"]
                self._transition(req["target_id"], "RESOLVED", approver,
                                 f"manual ({req['requested_by']} / approved {approver}): {reason}", event_ts)
                self.db.execute("UPDATE break_case SET resolution='MANUAL', resolved_event_ts=? WHERE break_id=?",
                                (event_ts, req["target_id"]))

    def close(self, bid: str, user: str, event_ts: int) -> None:
        with self.db.transaction():
            self._transition(bid, "CLOSED", user, "closed", event_ts)

    # ---- reporting ----------------------------------------------------------------------------
    def open_breaks(self) -> list[dict[str, Any]]:
        return self.db.query(f"SELECT * FROM break_case WHERE state IN ({','.join('?' * len(ACTIVE))}) ORDER BY break_id",
                             ACTIVE)

    def summary(self, now_event_ts: int) -> dict[str, Any]:
        rows = self.db.query("SELECT break_type, state, severity, detected_event_ts, trade_date, notional FROM break_case")
        out: dict[str, Any] = {"by_type": {}, "by_state": {}, "by_severity": {}, "age_buckets": {}, "open_notional": "0"}
        open_notional = Decimal(0)
        for r in rows:
            for k, col in (("by_type", "break_type"), ("by_state", "state"), ("by_severity", "severity")):
                out[k][r[col]] = out[k].get(r[col], 0) + 1
            if r["state"] in ACTIVE:
                b = age_bucket(r["detected_event_ts"], now_event_ts, r["trade_date"])
                out["age_buckets"][b] = out["age_buckets"].get(b, 0) + 1
                open_notional += Decimal(r["notional"] or 0)
        out["open_notional"] = format(open_notional, "f")
        return out

    def export_audit_csv(self) -> str:
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        w.writerow(["audit_id", "break_id", "from_state", "to_state", "actor", "reason", "event_ts"])
        for r in self.db.query("SELECT * FROM break_audit ORDER BY audit_id"):
            w.writerow([r["audit_id"], r["break_id"], r["from_state"], r["to_state"], r["actor"], r["reason"], r["event_ts"]])
        return buf.getvalue()


def age_bucket(detected_ts: int, now_ts: int, trade_date: str | None) -> str:
    age = now_ts - detected_ts
    if trade_date:
        td = date.fromisoformat(trade_date)
        pause = from_datetime(datetime.combine(td, time(20, 0), tzinfo=ET))
        if now_ts >= pause + 24 * NS_PER_HOUR:  # beyond the next session's pause ~ settlement day
            return "past-settle"
        if now_ts >= pause:
            return "past-pause"
    if age < 5 * NS_PER_MIN:
        return "0-5m"
    if age < 30 * NS_PER_MIN:
        return "5-30m"
    if age < 2 * NS_PER_HOUR:
        return "30m-2h"
    return "2h-pause"
