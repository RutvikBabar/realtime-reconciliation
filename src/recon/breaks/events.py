"""Break lifecycle events emitted by the matcher / enricher / snapshot reconciler onto the ``breaks`` topic."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from recon.ids import short_id


@dataclass(frozen=True, slots=True)
class Leg:
    source_id: str
    exec_id: str
    record_version: int
    event_id: str


@dataclass(frozen=True)
class BreakEvent:
    kind: str                 # RAISED | RESOLVED
    break_id: str
    break_type: str
    scope: str                # pair_id, or source_id for source-level breaks
    run_id: str
    mode: str
    event_ts: int             # event time at which this transition happened (watermark-driven)
    figi: str | None = None
    canonical_account_id: str | None = None
    trade_date: str | None = None
    qty: str | None = None
    notional: str | None = None
    legs: tuple[Leg, ...] = ()
    details: dict[str, Any] = field(default_factory=dict)
    resolution: str | None = None
    rule_version: str = ""

    def to_json(self) -> str:
        d = {
            "kind": self.kind, "break_id": self.break_id, "break_type": self.break_type, "scope": self.scope,
            "run_id": self.run_id, "mode": self.mode, "event_ts": self.event_ts, "figi": self.figi,
            "canonical_account_id": self.canonical_account_id, "trade_date": self.trade_date, "qty": self.qty,
            "notional": self.notional, "legs": [l.__dict__ if hasattr(l, "__dict__") else
                                                {"source_id": l.source_id, "exec_id": l.exec_id,
                                                 "record_version": l.record_version, "event_id": l.event_id}
                                                for l in self.legs],
            "details": self.details, "resolution": self.resolution, "rule_version": self.rule_version,
        }
        return json.dumps(d, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_json(cls, data: str | bytes) -> BreakEvent:
        r = json.loads(data)
        r["legs"] = tuple(Leg(**l) for l in r["legs"])
        return cls(**r)


def break_id(run_id: str, scope: str, break_type: str, *identity: str) -> str:
    """Deterministic: the same logical break always gets the same id (re-raise => REOPENED).

    ``run_id`` is deliberately NOT hashed: a REPLAY of a day yields the same break ids as LIVE, so the
    two can be diffed directly. Isolation between runs comes from mode gating + run_id columns.
    """
    del run_id
    return short_id("brk", scope, break_type, *sorted(identity))
