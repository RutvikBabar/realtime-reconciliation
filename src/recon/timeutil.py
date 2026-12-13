"""Nanosecond UTC timestamps.

All event time inside the pipeline is an ``int`` of nanoseconds since the Unix epoch, UTC.
Python ``datetime`` only carries microseconds, so we never round-trip through it for storage.
Timezone conversion to America/New_York happens only inside ``recon.dates``.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

NS_PER_US = 1_000
NS_PER_MS = 1_000_000
NS_PER_S = 1_000_000_000
NS_PER_MIN = 60 * NS_PER_S
NS_PER_HOUR = 60 * NS_PER_MIN

_ISO_RE = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:?\d{2})?$"
)


def parse_duration(value: str | int) -> int:
    """'5m', '30s', '2h', '250ms', '1d' or raw ns int -> ns."""
    if isinstance(value, int):
        return value
    m = re.fullmatch(r"\s*(\d+)\s*(ns|us|ms|s|m|h|d)\s*", value)
    if not m:
        raise ValueError(f"bad duration {value!r}")
    n, unit = int(m.group(1)), m.group(2)
    mult = {"ns": 1, "us": NS_PER_US, "ms": NS_PER_MS, "s": NS_PER_S, "m": NS_PER_MIN,
            "h": NS_PER_HOUR, "d": 24 * NS_PER_HOUR}[unit]
    return n * mult


def from_datetime(dt: datetime, extra_ns: int = 0) -> int:
    if dt.tzinfo is None:
        raise ValueError("naive datetime refused; timezone must be explicit")
    delta = dt.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * NS_PER_S + delta.microseconds * NS_PER_US + extra_ns


def to_datetime(ts_ns: int, tz: timezone | ZoneInfo = UTC) -> datetime:
    """Lossy (drops sub-microsecond) – for display and calendar math only."""
    secs, rem = divmod(ts_ns, NS_PER_S)
    return (datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=secs, microseconds=rem // NS_PER_US)).astimezone(tz)


def parse_iso(value: str, default_tz: str | None = None) -> int:
    """Parse ISO-8601 with up to 9 fractional digits. Naive strings need ``default_tz``."""
    m = _ISO_RE.match(value.strip())
    if not m:
        raise ValueError(f"bad ISO timestamp {value!r}")
    y, mo, dd, hh, mi, ss, frac, off = m.groups()
    frac_ns = int((frac or "").ljust(9, "0")) if frac else 0
    if off is None:
        if default_tz is None:
            raise ValueError(f"timestamp {value!r} has no offset and no source timezone configured")
        tz: timezone | ZoneInfo = ZoneInfo(default_tz)
    elif off == "Z":
        tz = UTC
    else:
        sign = 1 if off[0] == "+" else -1
        o = off[1:].replace(":", "")
        tz = timezone(sign * timedelta(hours=int(o[:2]), minutes=int(o[2:])))
    dt = datetime(int(y), int(mo), int(dd), int(hh), int(mi), int(ss), tzinfo=tz)
    if isinstance(tz, ZoneInfo):
        _assert_unambiguous(dt, value)
    return from_datetime(dt, frac_ns)


def parse_with_format(value: str, fmt: str, tz: str) -> int:
    """strptime-based parse; nanosecond tail beyond %f (6 digits) is preserved."""
    value = value.strip()
    extra_ns = 0
    if "%f" in fmt:
        # strptime's %f takes at most 6 digits; peel off digits 7-9 ourselves.
        m = re.search(r"\.(\d{7,9})(?!\d)", value)
        if m:
            digits = m.group(1)
            extra_ns = int(digits[6:].ljust(3, "0"))
            value = value[: m.start(1) + 6] + value[m.end(1):]
    dt = datetime.strptime(value, fmt)
    if dt.tzinfo is None:
        zone = ZoneInfo(tz) if tz != "UTC" else UTC
        dt = dt.replace(tzinfo=zone)
        if isinstance(zone, ZoneInfo):
            _assert_unambiguous(dt, value)
    return from_datetime(dt, extra_ns)


def _assert_unambiguous(dt: datetime, raw: str) -> None:
    """Local wall-clock times in a DST fold or gap are ambiguous; refuse rather than guess."""
    zone = dt.tzinfo
    a = dt.replace(fold=0).astimezone(UTC)
    b = dt.replace(fold=1).astimezone(UTC)
    if a != b:
        raise ValueError(f"ambiguous local time {raw!r} in {zone} (DST fold/gap); source must send UTC or an offset")


def fmt_iso(ts_ns: int) -> str:
    """Canonical rendering: 'YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ'."""
    secs, rem = divmod(ts_ns, NS_PER_S)
    dt = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=secs)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{rem:09d}Z"
