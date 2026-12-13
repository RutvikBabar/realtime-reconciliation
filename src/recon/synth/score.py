"""Score a run against the generator's labels: precision, recall, false-break rate, late auto-resolution."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from recon.synth.generator import SyntheticDay


@dataclass
class Score:
    expected: int
    detected: int
    true_positive: int
    precision: float
    recall: float
    false_break_rate: float
    missed: list[tuple[str, str, str]] = field(default_factory=list)
    false_breaks: list[tuple[str, str, str]] = field(default_factory=list)
    late_total: int = 0
    late_auto_resolved: int = 0
    by_type: dict[str, tuple[int, int]] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if k not in ("missed", "false_breaks")} | {
            "missed_sample": self.missed[:10], "false_sample": self.false_breaks[:10]}


def final_open(events: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Fold RAISED/RESOLVED events into the set of breaks still open at the end of the run."""
    state: dict[str, dict[str, Any]] = {}
    for e in events:
        if e["kind"] == "RAISED":
            state[e["break_id"]] = e
        elif e["kind"] == "RESOLVED":
            state.pop(e["break_id"], None)
    return state


def label_of(e: dict[str, Any], day: SyntheticDay) -> tuple[str, str, str]:
    bt = e["break_type"]
    legs = e.get("legs") or []
    if bt in ("AGGREGATE_QTY_MISMATCH",) or (e.get("details") or {}).get("group_key"):
        keys = {day.block_map.get((l["source_id"], l["exec_id"])) for l in legs} - {None}
    else:
        keys = {day.id_map.get((l["source_id"], l["exec_id"])) for l in legs} - {None}
        if not keys:
            keys = {day.block_map.get((l["source_id"], l["exec_id"])) for l in legs} - {None}
    key = sorted(keys)[0] if keys else "?"
    return (e["scope"], bt, key)


def score(day: SyntheticDay, events: list[dict[str, Any]], *, ignore_types: tuple[str, ...] = ("SOURCE_LATE",)) -> Score:
    open_ = final_open(events)
    detected = {label_of(e, day) for e in open_.values()
                if e["break_type"] not in ignore_types and not e["scope"].startswith("snapshot:")}
    expected = {(x.scope, x.break_type, x.key) for x in day.expected if x.final == "OPEN"}
    tp = detected & expected
    fp = detected - expected
    fn = expected - detected
    n_items = max(1, len(day.truth))
    by_type: dict[str, tuple[int, int]] = {}
    exp_c = Counter(t for _, t, _ in expected)
    tp_c = Counter(t for _, t, _ in tp)
    for t in sorted(exp_c):
        by_type[t] = (tp_c[t], exp_c[t])
    # Late arrivals: every late-injected truth id must have had a break auto-resolved as AUTO_MATCHED_LATE.
    raised_by_id = {e["break_id"]: e for e in events if e["kind"] == "RAISED"}
    late_ok = set()
    for e in events:
        if e["kind"] == "RESOLVED" and e.get("resolution") == "AUTO_MATCHED_LATE" and e["break_id"] in raised_by_id:
            late_ok.add(label_of(raised_by_id[e["break_id"]], day)[2])
    return Score(
        expected=len(expected), detected=len(detected), true_positive=len(tp),
        precision=len(tp) / len(detected) if detected else 1.0,
        recall=len(tp) / len(expected) if expected else 1.0,
        false_break_rate=len(fp) / n_items,
        missed=sorted(fn), false_breaks=sorted(fp),
        late_total=len(day.late_truth_ids), late_auto_resolved=len(day.late_truth_ids & late_ok),
        by_type=by_type,
    )
