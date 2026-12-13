from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from recon.dates import TradingCalendar, load_calendar
from recon.timeutil import from_datetime

ROOT = Path(__file__).resolve().parents[1]
ET = ZoneInfo("America/New_York")


@pytest.fixture(scope="session")
def root() -> Path:
    return ROOT


@pytest.fixture(scope="session")
def cal() -> TradingCalendar:
    return load_calendar(ROOT / "config" / "calendar" / "us_equities.yaml")


def et_ns(y: int, mo: int, d: int, h: int, mi: int, s: int = 0, us: int = 0, *, fold: int = 0, ns: int = 0) -> int:
    return from_datetime(datetime(y, mo, d, h, mi, s, us, tzinfo=ET, fold=fold), ns)
