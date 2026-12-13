"""Versioned configuration: sources.yaml, match_pairs.yaml, severities.yaml.

Every config file has a ``version``; the pipeline stamps versions onto every output (K-30).
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from recon.numeric import d
from recon.timeutil import parse_duration


def _load(path: Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def file_version(path: Path) -> str:
    """Content hash of a config file: changes whenever the file changes, even if git is absent."""
    return hashlib.sha256(path.read_bytes()).hexdigest()[:12]


@dataclass(frozen=True)
class SlaWindow:
    label: str
    cutoff_local: time
    expected_by_local: time


@dataclass(frozen=True)
class SourceConfig:
    source_id: str
    mapping: str
    transport: dict[str, Any]
    mode: str = "SHADOW"
    settlement_cycle: str = "T+1"
    max_out_of_order: int = 0          # ns; bounded out-of-orderness for data-derived watermarks
    idle_heartbeat_lag_bound: int | None = None
    cutoff_heartbeat: bool = False     # file sources: completeness marker cutoff advances watermark
    sla: tuple[SlaWindow, ...] = ()
    default_venue: str | None = None


@dataclass(frozen=True)
class SourcesConfig:
    version: str
    sources: dict[str, SourceConfig]

    @classmethod
    def load(cls, path: str | Path) -> SourcesConfig:
        path = Path(path)
        raw = _load(path)
        out: dict[str, SourceConfig] = {}
        for sid, s in raw["sources"].items():
            sla = tuple(
                SlaWindow(
                    w["label"],
                    time.fromisoformat(w["cutoff_local"]),
                    time.fromisoformat(w["expected_by_local"]),
                )
                for w in s.get("sla", []) or []
            )
            out[sid] = SourceConfig(
                source_id=sid,
                mapping=s["mapping"],
                transport=dict(s["transport"]),
                mode=s.get("mode", "SHADOW"),
                settlement_cycle=s.get("settlement_cycle", "T+1"),
                max_out_of_order=parse_duration(s.get("max_out_of_order", 0)),
                idle_heartbeat_lag_bound=parse_duration(s["idle_heartbeat_lag_bound"]) if s.get("idle_heartbeat_lag_bound") else None,
                cutoff_heartbeat=bool(s.get("cutoff_heartbeat", False)),
                sla=sla,
                default_venue=s.get("default_venue"),
            )
        return cls(version=f"{raw['version']}#{file_version(path)}", sources=out)


@dataclass(frozen=True)
class Tolerances:
    price_abs: Decimal = Decimal("0")
    price_bps: Decimal = Decimal("0")
    qty_abs: Decimal = Decimal("0")
    time_window: int = 0               # ns, for natural-key passes
    vwap_round_places: int | None = None
    vwap_rounding: str = "ROUND_HALF_UP"

    def price_ok(self, a: Decimal, b: Decimal) -> bool:
        diff = abs(a - b)
        if diff <= self.price_abs:
            return True
        if self.price_bps > 0 and b != 0:
            return diff * Decimal(10000) <= self.price_bps * abs(b)
        return False

    def qty_ok(self, a: Decimal, b: Decimal) -> bool:
        return abs(a - b) <= self.qty_abs


@dataclass(frozen=True)
class PassSpec:
    name: str
    kind: str  # "id" | "natural" | "aggregate"
    left_key: tuple[str, ...]
    right_key: tuple[str, ...]


@dataclass(frozen=True)
class PairConfig:
    pair_id: str
    left_sources: tuple[str, ...]
    right_sources: tuple[str, ...]
    passes: tuple[PassSpec, ...]
    tolerances: Tolerances
    grace_period: int
    allowed_lateness: int
    aggregation_group_key: tuple[str, ...] = ()
    aggregation_eligibility: str | None = None  # field whose presence routes an item to aggregate matching
    left_filter: dict[str, tuple[str, ...]] = field(default_factory=dict)
    right_filter: dict[str, tuple[str, ...]] = field(default_factory=dict)
    compare_fields: tuple[str, ...] = ("side", "qty", "price", "derived_settle_date")

    @property
    def sources(self) -> tuple[str, ...]:
        return self.left_sources + self.right_sources

    def side_of(self, source_id: str) -> str | None:
        if source_id in self.left_sources:
            return "L"
        if source_id in self.right_sources:
            return "R"
        return None


@dataclass(frozen=True)
class MatchConfig:
    version: str
    pairs: tuple[PairConfig, ...]

    @classmethod
    def load(cls, path: str | Path) -> MatchConfig:
        path = Path(path)
        raw = _load(path)
        pairs = []
        for p in raw["pairs"]:
            t = p.get("tolerances") or {}
            tol = Tolerances(
                price_abs=d(str(t.get("price_abs", "0"))),
                price_bps=d(str(t.get("price_bps", "0"))),
                qty_abs=d(str(t.get("qty_abs", "0"))),
                time_window=parse_duration(t.get("time_window", 0)),
                vwap_round_places=t.get("vwap_round_places"),
                vwap_rounding=t.get("vwap_rounding", "ROUND_HALF_UP"),
            )
            passes = tuple(
                PassSpec(
                    name=x["name"],
                    kind=x["kind"],
                    left_key=tuple(x.get("left_key", x.get("key", ()))),
                    right_key=tuple(x.get("right_key", x.get("key", ()))),
                )
                for x in p["key_passes"]
            )
            agg = p.get("aggregation") or {}
            pairs.append(PairConfig(
                pair_id=p["pair_id"],
                left_sources=tuple(p["left"]),
                right_sources=tuple(p["right"]),
                passes=passes,
                tolerances=tol,
                grace_period=parse_duration(p["grace_period"]),
                allowed_lateness=parse_duration(p["allowed_lateness"]),
                aggregation_group_key=tuple(agg.get("group_key", ())),
                aggregation_eligibility=agg.get("eligibility_field"),
                left_filter={k: tuple(v) for k, v in (p.get("left_filter") or {}).items()},
                right_filter={k: tuple(v) for k, v in (p.get("right_filter") or {}).items()},
                compare_fields=tuple(p.get("compare_fields", ("side", "qty", "price", "derived_settle_date"))),
            ))
        return cls(version=f"{raw['version']}#{file_version(path)}", pairs=tuple(pairs))


@dataclass(frozen=True)
class SeverityConfig:
    version: str
    base: dict[str, str]
    notional_thresholds: tuple[tuple[Decimal, str], ...]  # ascending; first threshold >= notional wins

    @classmethod
    def load(cls, path: str | Path) -> SeverityConfig:
        path = Path(path)
        raw = _load(path)
        th = tuple(sorted(((d(str(x["min_notional"])), x["severity"]) for x in raw["notional_escalation"]),
                          key=lambda x: x[0]))
        return cls(version=f"{raw['version']}#{file_version(path)}", base=dict(raw["base"]), notional_thresholds=th)

    def severity(self, break_type: str, notional: Decimal | None) -> str:
        order = ["LOW", "MED", "HIGH", "CRIT"]
        sev = self.base.get(break_type, "MED")
        if notional is not None:
            for threshold, s in self.notional_thresholds:
                if abs(notional) >= threshold and order.index(s) > order.index(sev):
                    sev = s
        return sev
