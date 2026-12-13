"""Canonical data model (Section 2 of the plan).

Events are immutable dataclasses. Serialization is canonical JSON (sorted keys, no whitespace,
decimals as 8dp strings, timestamps as integer nanoseconds) so the same event always produces
the same bytes. That property is what replay byte-identity rests on.
"""

from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass, field, fields, replace
from datetime import date
from decimal import Decimal
from enum import StrEnum
from typing import Any, Self

from recon import SCHEMA_VERSION
from recon.numeric import d, d_str


class Mode(StrEnum):
    LIVE = "LIVE"
    SHADOW = "SHADOW"
    REPLAY = "REPLAY"


class SourceType(StrEnum):
    INTERNAL = "INTERNAL"
    BROKER = "BROKER"
    CLEARING = "CLEARING"
    CUSTODIAN = "CUSTODIAN"
    PRIME_BROKER = "PRIME_BROKER"
    VENUE = "VENUE"


class EntityType(StrEnum):
    EXECUTION = "EXECUTION"
    ALLOCATION = "ALLOCATION"
    POSITION = "POSITION"
    CASH = "CASH"
    CORP_ACTION = "CORP_ACTION"
    STATUS = "STATUS"
    HEARTBEAT = "HEARTBEAT"
    WATERMARK = "WATERMARK"  # internal: enricher -> matcher in-band watermark marker


class Action(StrEnum):
    NEW = "NEW"
    AMEND = "AMEND"
    CANCEL = "CANCEL"
    BUST = "BUST"
    SNAPSHOT = "SNAPSHOT"


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"
    SELL_SHORT = "SELL_SHORT"
    SELL_SHORT_EXEMPT = "SELL_SHORT_EXEMPT"

    @property
    def direction(self) -> int:
        return 1 if self is Side.BUY else -1


class Session(StrEnum):
    NIGHT = "NIGHT"
    EARLY = "EARLY"
    CORE = "CORE"
    LATE = "LATE"
    PAUSE_ANOMALY = "PAUSE_ANOMALY"
    WEEKEND_ANOMALY = "WEEKEND_ANOMALY"
    UNKNOWN = "UNKNOWN"


class SettlementCycle(StrEnum):
    T1 = "T+1"
    T0 = "T+0"
    CASH = "CASH"
    SELLER_OPT = "SELLER_OPT"


# --------------------------------------------------------------------------------------------
# Serialization helpers


_FIELD_NAMES: dict[type, tuple[str, ...]] = {}


def _field_names(cls: type) -> tuple[str, ...]:
    names = _FIELD_NAMES.get(cls)
    if names is None:
        names = _FIELD_NAMES[cls] = tuple(f.name for f in fields(cls))
    return names


def _to_json_value(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, Decimal):
        return d_str(v)
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, StrEnum):
        return v.value
    if isinstance(v, dict):
        return {str(k): _to_json_value(x) for k, x in sorted(v.items())}
    if isinstance(v, (list, tuple)):
        return [_to_json_value(x) for x in v]
    if dataclasses.is_dataclass(v):
        return {n: _to_json_value(getattr(v, n)) for n in _field_names(type(v))}
    if isinstance(v, float):
        raise TypeError("float in canonical model")
    raise TypeError(f"cannot serialize {type(v).__name__}")


def canonical_json(obj: Any) -> str:
    return json.dumps(_to_json_value(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _opt_date(v: Any) -> date | None:
    if v is None or v == "":
        return None
    return v if isinstance(v, date) else date.fromisoformat(str(v))


def _opt_dec(v: Any) -> Decimal | None:
    return None if v is None or v == "" else d(v)


# --------------------------------------------------------------------------------------------
# Payloads


@dataclass(frozen=True, slots=True)
class Execution:
    exec_id: str
    side: Side
    qty: Decimal
    price: Decimal
    exec_ts_utc: int
    source_symbol: str
    source_account: str
    source_symbol_type: str = "TICKER"  # TICKER | CUSIP | ISIN | FIGI
    order_id: str | None = None
    alt_ids: dict[str, str] = field(default_factory=dict)
    currency: str = "USD"
    fractional_qty_flag: bool = False
    clearing_firm_id: str | None = None
    contra_broker_mpid: str | None = None
    venue_raw: str | None = None
    source_trade_date: date | None = None
    source_clearing_date: date | None = None
    source_settle_date: date | None = None
    source_session_id: str | None = None  # FIX 336 TradingSessionID, preserved raw
    fees: Decimal | None = None
    commission: Decimal | None = None
    # ---- populated by the Enricher only ----
    figi: str | None = None
    cusip: str | None = None
    isin: str | None = None
    ticker: str | None = None
    venue: str | None = None
    session: Session | None = None
    canonical_account_id: str | None = None
    derived_trade_date: date | None = None
    derived_clearing_date: date | None = None
    settlement_cycle: SettlementCycle | None = None
    derived_settle_date: date | None = None
    date_rule_version: str | None = None
    date_flags: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Self:
        return cls(
            exec_id=str(raw["exec_id"]),
            side=Side(raw["side"]),
            qty=d(raw["qty"]),
            price=d(raw["price"]),
            exec_ts_utc=int(raw["exec_ts_utc"]),
            source_symbol=str(raw["source_symbol"]),
            source_account=str(raw["source_account"]),
            source_symbol_type=raw.get("source_symbol_type") or "TICKER",
            order_id=raw.get("order_id"),
            alt_ids=dict(raw.get("alt_ids") or {}),
            currency=raw.get("currency") or "USD",
            fractional_qty_flag=bool(raw.get("fractional_qty_flag", False)),
            clearing_firm_id=raw.get("clearing_firm_id"),
            contra_broker_mpid=raw.get("contra_broker_mpid"),
            venue_raw=raw.get("venue_raw"),
            source_trade_date=_opt_date(raw.get("source_trade_date")),
            source_clearing_date=_opt_date(raw.get("source_clearing_date")),
            source_settle_date=_opt_date(raw.get("source_settle_date")),
            source_session_id=raw.get("source_session_id"),
            fees=_opt_dec(raw.get("fees")),
            commission=_opt_dec(raw.get("commission")),
            figi=raw.get("figi"),
            cusip=raw.get("cusip"),
            isin=raw.get("isin"),
            ticker=raw.get("ticker"),
            venue=raw.get("venue"),
            session=Session(raw["session"]) if raw.get("session") else None,
            canonical_account_id=raw.get("canonical_account_id"),
            derived_trade_date=_opt_date(raw.get("derived_trade_date")),
            derived_clearing_date=_opt_date(raw.get("derived_clearing_date")),
            settlement_cycle=SettlementCycle(raw["settlement_cycle"]) if raw.get("settlement_cycle") else None,
            derived_settle_date=_opt_date(raw.get("derived_settle_date")),
            date_rule_version=raw.get("date_rule_version"),
            date_flags=tuple(raw.get("date_flags") or ()),
        )

    @property
    def notional(self) -> Decimal:
        return self.qty * self.price

    @property
    def is_enriched(self) -> bool:
        return self.figi is not None and self.derived_trade_date is not None


@dataclass(frozen=True, slots=True)
class Heartbeat:
    source_clock_utc: int


@dataclass(frozen=True, slots=True)
class WatermarkMarker:
    """In-band watermark broadcast into every enriched partition (see docs/architecture.md §WM)."""

    source_id: str
    watermark_utc: int


@dataclass(frozen=True, slots=True)
class Position:
    as_of_ts_utc: int
    business_date: date
    source_account: str
    source_symbol: str
    qty_td_long: Decimal
    qty_td_short: Decimal
    qty_sd_long: Decimal
    qty_sd_short: Decimal
    qty_pending_settle: Decimal = Decimal("0")
    source_cutoff_label: str | None = None
    canonical_account_id: str | None = None
    figi: str | None = None


@dataclass(frozen=True, slots=True)
class Cash:
    as_of_ts_utc: int
    business_date: date
    source_account: str
    currency: str
    balance: Decimal
    balance_type: str  # LEDGER | AVAILABLE | PROJECTED
    canonical_account_id: str | None = None


@dataclass(frozen=True, slots=True)
class Status:
    exec_id: str
    status: str  # CAPTURED | ACCEPTED | REJECTED | CLEARED | SETTLED | FAILED | BUSTED
    status_ts_utc: int
    ref_exec_id: str | None = None
    reason_code: str | None = None


Payload = Execution | Heartbeat | WatermarkMarker | Position | Cash | Status

_PAYLOAD_TYPES: dict[EntityType, type] = {
    EntityType.EXECUTION: Execution,
    EntityType.HEARTBEAT: Heartbeat,
    EntityType.WATERMARK: WatermarkMarker,
    EntityType.POSITION: Position,
    EntityType.CASH: Cash,
    EntityType.STATUS: Status,
}


# --------------------------------------------------------------------------------------------
# Envelope


@dataclass(frozen=True, slots=True)
class Event:
    event_id: str
    run_id: str
    mode: Mode
    source_id: str
    source_type: SourceType
    entity_type: EntityType
    record_version: int
    action: Action
    payload: Payload
    is_correction: bool = False
    ref_exec_id: str | None = None
    raw_ref: str | None = None
    ingest_batch_id: str | None = None
    ingest_ts_utc: int = 0  # SLA/lag metrics only; never read by matching logic
    source_ts_utc: int | None = None
    mapping_version: str = "unversioned"
    schema_version: str = SCHEMA_VERSION
    stage: str = "staging"  # staging | enriched

    @property
    def execution(self) -> Execution:
        if not isinstance(self.payload, Execution):
            raise TypeError(f"event {self.event_id} is {self.entity_type}, not EXECUTION")
        return self.payload

    @property
    def idempotency_key(self) -> tuple[str, str, str, int]:
        key_id = self.payload.exec_id if isinstance(self.payload, Execution) else self.event_id
        return (self.run_id, self.source_id, key_id, self.record_version)

    @property
    def event_time(self) -> int:
        """The event-time instant this event proves the source has reached."""
        p = self.payload
        if isinstance(p, Heartbeat):
            return p.source_clock_utc
        if isinstance(p, WatermarkMarker):
            return p.watermark_utc
        if isinstance(p, Execution):
            if self.action is Action.NEW:
                return p.exec_ts_utc
            return self.source_ts_utc if self.source_ts_utc is not None else p.exec_ts_utc
        if isinstance(p, (Position, Cash)):
            return p.as_of_ts_utc
        if isinstance(p, Status):
            return p.status_ts_utc
        raise TypeError(type(p))

    def with_payload(self, payload: Payload, **changes: Any) -> Event:
        return replace(self, payload=payload, **changes)

    def to_json(self) -> str:
        return canonical_json(self)

    def to_bytes(self) -> bytes:
        return self.to_json().encode("utf-8")

    @classmethod
    def from_json(cls, data: str | bytes) -> Event:
        raw = json.loads(data)
        et = EntityType(raw["entity_type"])
        ptype = _PAYLOAD_TYPES[et]
        praw = raw["payload"]
        payload: Payload
        if ptype is Execution:
            payload = Execution.from_dict(praw)
        elif ptype is Position:
            payload = Position(
                as_of_ts_utc=int(praw["as_of_ts_utc"]),
                business_date=date.fromisoformat(praw["business_date"]),
                source_account=praw["source_account"],
                source_symbol=praw["source_symbol"],
                qty_td_long=d(praw["qty_td_long"]),
                qty_td_short=d(praw["qty_td_short"]),
                qty_sd_long=d(praw["qty_sd_long"]),
                qty_sd_short=d(praw["qty_sd_short"]),
                qty_pending_settle=d(praw.get("qty_pending_settle", "0")),
                source_cutoff_label=praw.get("source_cutoff_label"),
                canonical_account_id=praw.get("canonical_account_id"),
                figi=praw.get("figi"),
            )
        elif ptype is Cash:
            payload = Cash(
                as_of_ts_utc=int(praw["as_of_ts_utc"]),
                business_date=date.fromisoformat(praw["business_date"]),
                source_account=praw["source_account"],
                currency=praw["currency"],
                balance=d(praw["balance"]),
                balance_type=praw["balance_type"],
                canonical_account_id=praw.get("canonical_account_id"),
            )
        else:
            payload = ptype(**praw)
        return cls(
            event_id=raw["event_id"],
            run_id=raw["run_id"],
            mode=Mode(raw["mode"]),
            source_id=raw["source_id"],
            source_type=SourceType(raw["source_type"]),
            entity_type=et,
            record_version=int(raw["record_version"]),
            action=Action(raw["action"]),
            payload=payload,
            is_correction=bool(raw.get("is_correction", False)),
            ref_exec_id=raw.get("ref_exec_id"),
            raw_ref=raw.get("raw_ref"),
            ingest_batch_id=raw.get("ingest_batch_id"),
            ingest_ts_utc=int(raw.get("ingest_ts_utc", 0)),
            source_ts_utc=raw.get("source_ts_utc"),
            mapping_version=raw.get("mapping_version", "unversioned"),
            schema_version=raw.get("schema_version", SCHEMA_VERSION),
            stage=raw.get("stage", "staging"),
        )
