"""Declarative YAML mapping engine (plan §3.3).

A mapping spec turns one source-native record into zero or one *staging* event. Transforms are pure
functions; the engine never looks up reference data or derives business dates (that is the
Enricher's job), which is what keeps adapters stateless.

Spec shape (see mappings/*.yaml)::

    source_id: example_broker_fix
    source_type: BROKER
    format: fix
    mapping_version: example_broker_fix@1
    timezone: UTC
    rules:
      - when: {field: "35", equals: "0"}           # first matching rule wins
        entity_type: HEARTBEAT
        fields: {source_clock_utc: {from: "52", transform: [timestamp], format: "%Y%m%d-%H:%M:%S.%f"}}
      - when: {field: "35", equals: "8"}
        entity_type: EXECUTION
        envelope: {action: {...}, record_version: {...}, ref_exec_id: {...}, ...}
        fields: {exec_id: {from: "17"}, alt_ids.order_ref: {from: "11"}, ...}
      - when: {always: true}
        skip: true
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from recon.ids import deterministic_ulid
from recon.model import (
    Action,
    Cash,
    EntityType,
    Event,
    Execution,
    Heartbeat,
    Mode,
    Position,
    SourceType,
    Status,
)
from recon.numeric import d
from recon.timeutil import NS_PER_MS, parse_iso, parse_with_format


class MappingError(ValueError):
    pass


# ---- pure transforms ---------------------------------------------------------------------------

def _timestamp(v: Any, spec: dict[str, Any], tz: str) -> int:
    if isinstance(v, int):
        unit = spec.get("unit", "ns")
        return v * {"ns": 1, "us": 1_000, "ms": NS_PER_MS, "s": 1_000_000_000}[unit]
    s = str(v)
    fmt = spec.get("format")
    zone = spec.get("tz", tz)
    return parse_with_format(s, fmt, zone) if fmt else parse_iso(s, default_tz=zone)


def _date(v: Any, spec: dict[str, Any], tz: str) -> str:
    fmt = spec.get("format")
    if fmt:
        return datetime.strptime(str(v), fmt).date().isoformat()
    return date.fromisoformat(str(v)).isoformat()


TRANSFORMS: dict[str, Callable[[Any, dict[str, Any], str], Any]] = {
    "strip": lambda v, s, tz: str(v).strip(),
    "upper": lambda v, s, tz: str(v).upper(),
    "lower": lambda v, s, tz: str(v).lower(),
    "str": lambda v, s, tz: str(v),
    "int": lambda v, s, tz: int(str(v).strip()),
    "decimal": lambda v, s, tz: d(v),
    "abs_decimal": lambda v, s, tz: abs(d(v)),
    "bool": lambda v, s, tz: str(v).strip().upper() in ("Y", "YES", "TRUE", "1", "T"),
    "timestamp": _timestamp,
    "date": _date,
    "share_class_slash_to_dot": lambda v, s, tz: str(v).replace("/", "."),  # BRK/A -> BRK.A (K-13)
}


@dataclass(frozen=True, slots=True)
class FieldSpec:
    name: str
    source: str | None
    const: Any
    default: Any
    has_default: bool
    value_map: dict[str, Any] | None
    transforms: tuple[str, ...]
    options: dict[str, Any]
    required: bool

    @classmethod
    def parse(cls, name: str, raw: Any) -> FieldSpec:
        if not isinstance(raw, dict):
            raw = {"const": raw}
        for t in raw.get("transform", []) or []:
            if t not in TRANSFORMS:
                raise MappingError(f"{name}: unknown transform {t!r}")
        return cls(
            name=name,
            source=raw.get("from"),
            const=raw.get("const"),
            default=raw.get("default"),
            has_default="default" in raw,
            value_map={str(k): v for k, v in raw["map"].items()} if raw.get("map") else None,
            transforms=tuple(raw.get("transform", []) or []),
            options={k: v for k, v in raw.items() if k in ("format", "tz", "unit")},
            required=bool(raw.get("required", False)),
        )

    def apply(self, rec: dict[str, Any], tz: str) -> Any:
        if self.source is None:
            value = self.const
        else:
            value = _lookup(rec, self.source)
        if value is None or value == "":
            if self.has_default:
                return self.default
            if self.required:
                raise MappingError(f"required field {self.name!r} (from {self.source!r}) missing")
            return None
        if self.value_map is not None:
            key = str(value).strip()
            if key not in self.value_map:
                raise MappingError(f"{self.name}: unmapped value {value!r}")
            value = self.value_map[key]
        for t in self.transforms:
            try:
                value = TRANSFORMS[t](value, self.options, tz)
            except MappingError:
                raise
            except Exception as exc:  # noqa: BLE001 - every transform failure is a mapping failure
                raise MappingError(f"{self.name}: transform {t} failed on {value!r}: {exc}") from exc
        return value


def _lookup(rec: dict[str, Any], path: str) -> Any:
    cur: Any = rec
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


@dataclass(frozen=True, slots=True)
class Condition:
    field: str | None
    equals: Any
    one_of: tuple[str, ...] | None
    always: bool
    exists: bool = False

    @classmethod
    def parse(cls, raw: dict[str, Any]) -> Condition:
        return cls(raw.get("field"), raw.get("equals"),
                   tuple(str(x) for x in raw["in"]) if "in" in raw else None, bool(raw.get("always")),
                   bool(raw.get("exists")))

    def matches(self, rec: dict[str, Any]) -> bool:
        if self.always:
            return True
        v = _lookup(rec, self.field or "")
        if self.exists:
            return v is not None
        if self.one_of is not None:
            return v is not None and str(v) in self.one_of
        return v is not None and str(v) == str(self.equals)


@dataclass(frozen=True, slots=True)
class Rule:
    when: tuple[Condition, ...]
    entity_type: EntityType | None
    skip: bool
    envelope: dict[str, FieldSpec]
    fields: dict[str, FieldSpec]


_ENVELOPE_KEYS = {"action", "record_version", "ref_exec_id", "source_ts_utc", "is_correction"}


@dataclass(frozen=True)
class MappingSpec:
    source_id: str
    source_type: SourceType
    fmt: str
    mapping_version: str
    timezone: str
    rules: tuple[Rule, ...]
    format_options: dict[str, Any]

    @classmethod
    def load(cls, path: str | Path) -> MappingSpec:
        with open(path, encoding="utf-8") as fh:
            return cls.from_dict(yaml.safe_load(fh))

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> MappingSpec:
        rules = []
        for r in raw["rules"]:
            when = r["when"]
            conds = tuple(Condition.parse(c) for c in (when if isinstance(when, list) else [when]))
            env = {k: FieldSpec.parse(k, v) for k, v in (r.get("envelope") or {}).items()}
            bad = set(env) - _ENVELOPE_KEYS
            if bad:
                raise MappingError(f"unknown envelope keys {bad}")
            rules.append(Rule(
                when=conds,
                entity_type=EntityType(r["entity_type"]) if r.get("entity_type") else None,
                skip=bool(r.get("skip", False)),
                envelope=env,
                fields={k: FieldSpec.parse(k, v) for k, v in (r.get("fields") or {}).items()},
            ))
        return cls(
            source_id=raw["source_id"],
            source_type=SourceType(raw["source_type"]),
            fmt=raw["format"],
            mapping_version=str(raw["mapping_version"]),
            timezone=raw.get("timezone", "UTC"),
            rules=tuple(rules),
            format_options=dict(raw.get("format_options") or {}),
        )

    # ------------------------------------------------------------------------------------------
    def map_record(
        self,
        rec: dict[str, Any],
        *,
        run_id: str,
        mode: Mode,
        raw_ref: str,
        ingest_batch_id: str,
        ingest_ts_utc: int,
    ) -> Event | None:
        rule = next((r for r in self.rules if all(c.matches(rec) for c in r.when)), None)
        if rule is None:
            raise MappingError("no mapping rule matched record")
        if rule.skip:
            return None
        assert rule.entity_type is not None
        tz = self.timezone
        vals: dict[str, Any] = {}
        alt_ids: dict[str, str] = {}
        for name, spec in rule.fields.items():
            v = spec.apply(rec, tz)
            if name.startswith("alt_ids."):
                if v is not None:
                    alt_ids[name.removeprefix("alt_ids.")] = str(v)
            else:
                vals[name] = v
        env = {name: spec.apply(rec, tz) for name, spec in rule.envelope.items()}

        payload: Any
        try:
            if rule.entity_type is EntityType.EXECUTION:
                vals["alt_ids"] = alt_ids
                payload = Execution.from_dict({k: v for k, v in vals.items() if v is not None})
            elif rule.entity_type is EntityType.HEARTBEAT:
                payload = Heartbeat(source_clock_utc=int(vals["source_clock_utc"]))
            elif rule.entity_type is EntityType.POSITION:
                payload = Position(**{k: v for k, v in vals.items() if v is not None})
            elif rule.entity_type is EntityType.CASH:
                payload = Cash(**{k: v for k, v in vals.items() if v is not None})
            elif rule.entity_type is EntityType.STATUS:
                payload = Status(**{k: v for k, v in vals.items() if v is not None})
            else:
                raise MappingError(f"entity type {rule.entity_type} not mappable")
        except MappingError:
            raise
        except (KeyError, TypeError, ValueError) as exc:
            raise MappingError(f"cannot build {rule.entity_type}: {exc}") from exc

        action = Action(env.get("action") or ("NEW" if rule.entity_type is EntityType.EXECUTION else "SNAPSHOT"))
        version = int(env.get("record_version") or 1)
        src_ts = env.get("source_ts_utc")
        anchor_ns = src_ts if src_ts is not None else getattr(payload, "exec_ts_utc", None) or getattr(
            payload, "source_clock_utc", None) or ingest_ts_utc
        event_id = deterministic_ulid(anchor_ns // NS_PER_MS, self.source_id, raw_ref)
        return Event(
            event_id=event_id,
            run_id=run_id,
            mode=mode,
            source_id=self.source_id,
            source_type=self.source_type,
            entity_type=rule.entity_type,
            record_version=version,
            action=action,
            payload=payload,
            is_correction=bool(env.get("is_correction") or False),
            ref_exec_id=env.get("ref_exec_id"),
            raw_ref=raw_ref,
            ingest_batch_id=ingest_batch_id,
            ingest_ts_utc=ingest_ts_utc,
            source_ts_utc=src_ts,
            mapping_version=self.mapping_version,
            stage="staging",
        )
