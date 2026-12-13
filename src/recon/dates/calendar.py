"""Exchange trading calendar + settlement calendar, loaded from versioned config."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, time, timedelta
from pathlib import Path
from typing import Any

import yaml


def _t(v: str) -> time:
    hh, mm = v.split(":")
    return time(int(hh), int(mm))


@dataclass(frozen=True, slots=True)
class SessionBoundaries:
    """Local (America/New_York) session boundaries. Kept in config because venues may change them (K-06)."""

    night_start: time = time(21, 0)   # overnight session opens; trade date rolls to next business day
    night_end: time = time(4, 0)
    core_start: time = time(9, 30)
    core_end: time = time(16, 0)
    late_end: time = time(20, 0)      # pause window runs late_end -> night_start
    early_close_core_end: time = time(13, 0)
    early_close_extended_end: time = time(17, 0)

    @classmethod
    def from_dict(cls, raw: dict[str, str]) -> SessionBoundaries:
        return cls(**{k: _t(v) for k, v in raw.items()})


@dataclass(frozen=True, slots=True)
class TradingCalendar:
    version: str
    valid_from: date
    valid_to: date
    timezone: str = "America/New_York"
    trading_holidays: frozenset[date] = frozenset()
    early_closes: frozenset[date] = frozenset()
    settlement_holidays: frozenset[date] = frozenset()
    # Business days whose *preceding* overnight session does not run (venue-specific overrides).
    overnight_closed: frozenset[date] = frozenset()
    sessions: SessionBoundaries = field(default_factory=SessionBoundaries)
    # Venues (MIC) allowed to report late prints in the 20:00-21:00 pause.
    pause_late_print_venues: frozenset[str] = frozenset()

    def _check(self, d: date) -> None:
        if not (self.valid_from <= d <= self.valid_to):
            raise CalendarExpiredError(
                f"date {d} outside calendar {self.version} validity [{self.valid_from}, {self.valid_to}]"
            )

    def is_trading_day(self, d: date) -> bool:
        self._check(d)
        return d.weekday() < 5 and d not in self.trading_holidays

    def is_settlement_day(self, d: date) -> bool:
        self._check(d)
        return d.weekday() < 5 and d not in self.settlement_holidays

    def next_trading_day_on_or_after(self, d: date) -> date:
        while not self.is_trading_day(d):
            d += timedelta(days=1)
        return d

    def add_settlement_days(self, d: date, n: int) -> date:
        """T+n = the n-th settlement business day strictly after trade date ``d``.

        The trade date itself is NOT rolled first: a trade on Columbus Day (exchange open, banks
        closed) settles T+1 on Tuesday, same as Friday's trades. Only T+0 rolls forward.
        """
        cur = d
        if n == 0:
            while not self.is_settlement_day(cur):
                cur += timedelta(days=1)
            return cur
        for _ in range(n):
            cur += timedelta(days=1)
            while not self.is_settlement_day(cur):
                cur += timedelta(days=1)
        return cur

    def overnight_runs_into(self, trade_day: date) -> bool:
        """Does an overnight session run whose trade date is ``trade_day``?"""
        return self.is_trading_day(trade_day) and trade_day not in self.overnight_closed

    def days_until_expiry(self, today: date) -> int:
        return (self.valid_to - today).days


class CalendarExpiredError(LookupError):
    """Raised instead of guessing when a date is outside the loaded calendar (K-04)."""


def calendar_from_dict(raw: dict[str, Any]) -> TradingCalendar:
    def dates(key: str) -> frozenset[date]:
        out: set[date] = set()
        for item in raw.get(key) or []:
            out.add(date.fromisoformat(item["date"] if isinstance(item, dict) else str(item)))
        return frozenset(out)

    trading = dates("trading_holidays")
    settle_extra = dates("settlement_only_holidays")
    return TradingCalendar(
        version=str(raw["version"]),
        valid_from=date.fromisoformat(str(raw["valid_from"])),
        valid_to=date.fromisoformat(str(raw["valid_to"])),
        timezone=raw.get("timezone", "America/New_York"),
        trading_holidays=trading,
        early_closes=dates("early_closes"),
        settlement_holidays=trading | settle_extra,
        overnight_closed=dates("overnight_closed"),
        sessions=SessionBoundaries.from_dict(raw.get("sessions") or {}),
        pause_late_print_venues=frozenset(raw.get("pause_late_print_venues") or []),
    )


def load_calendar(path: str | Path) -> TradingCalendar:
    with open(path, encoding="utf-8") as fh:
        return calendar_from_dict(yaml.safe_load(fh))
