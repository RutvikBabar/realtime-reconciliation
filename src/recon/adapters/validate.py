"""Staging-event validation. Failures route to ``dlq.adapter`` with a reason (never dropped)."""

from __future__ import annotations

from decimal import Decimal

from recon.model import Action, Event, Execution, Heartbeat
from recon.timeutil import parse_iso

_MIN_TS = parse_iso("2020-01-01T00:00:00Z")
_MAX_TS = parse_iso("2100-01-01T00:00:00Z")


class ValidationError(ValueError):
    pass


def validate_event(ev: Event) -> None:
    if not ev.event_id or len(ev.event_id) != 26:
        raise ValidationError("event_id must be a 26-char ULID")
    if ev.record_version < 1:
        raise ValidationError("record_version must be >= 1")
    p = ev.payload
    if isinstance(p, Execution):
        if not p.exec_id:
            raise ValidationError("exec_id empty")
        if not (_MIN_TS <= p.exec_ts_utc < _MAX_TS):
            raise ValidationError(f"exec_ts_utc out of range: {p.exec_ts_utc}")
        if ev.action is Action.NEW:
            if p.qty <= 0:
                raise ValidationError(f"qty must be > 0 on NEW, got {p.qty}")
            if p.price < 0:
                raise ValidationError(f"negative price {p.price}")
        if p.qty != p.qty.to_integral_value() and not p.fractional_qty_flag:
            raise ValidationError("fractional qty without fractional_qty_flag")
        if len(p.currency) != 3 or not p.currency.isupper():
            raise ValidationError(f"bad ISO-4217 currency {p.currency!r}")
        if ev.action in (Action.AMEND, Action.CANCEL, Action.BUST) and ev.record_version < 2:
            raise ValidationError(f"{ev.action} must carry record_version >= 2")
        for f in ("figi", "derived_trade_date", "canonical_account_id"):
            if getattr(p, f) is not None:
                raise ValidationError(f"adapter populated enriched field {f!r} (adapters are stateless)")
        if not isinstance(p.qty, Decimal) or not isinstance(p.price, Decimal):
            raise ValidationError("qty/price must be Decimal")
    elif isinstance(p, Heartbeat):
        if not (_MIN_TS <= p.source_clock_utc < _MAX_TS):
            raise ValidationError("heartbeat clock out of range")
