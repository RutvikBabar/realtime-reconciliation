"""23/5 date derivation (Section 5.2).

Rule summary, all in America/New_York local time, for an execution on local calendar day X:

* [21:00, 24:00)  NIGHT  -> trade date = next trading day after X   (valid iff X+1 is a trading day)
* [00:00, 04:00)  NIGHT  -> trade date = X                            (valid iff X is a trading day)
* [04:00, 09:30)  EARLY  -> X
* [09:30, close)  CORE   -> X        (close = 16:00, or 13:00 on early-close days)
* [close, 20:00)  LATE   -> X
* [20:00, 21:00)  PAUSE_ANOMALY: no session runs. Trade date is assigned *provisionally* with flag
                  ``PAUSE_PROVISIONAL_TD`` so the trade still reconciles, and the matcher raises a
                  SESSION_ANOMALY break. Venues listed in ``pause_late_print_venues`` get X without the flag.
* Any instant whose session is not running (weekend, holiday, Friday after 20:00, Sunday before 21:00)
  -> WEEKEND_ANOMALY (or UNKNOWN on holidays), provisional trade date = next trading day, flag
  ``NON_SESSION_TIME`` -- unless the record is an as-of correction.

The validity rule makes holidays fall out naturally: Sunday 21:00 before MLK day is *not* a session
(X+1 is a holiday), while Monday 21:00 on MLK day *is* (it trades for Tuesday).

DST note: US clocks change at 02:00 on a Sunday, when no 23/5 session is running. What does change
is the UTC instant of the Sunday 21:00 open (01:00Z under EDT, 02:00Z under EST); we always convert
from UTC with zoneinfo, so the local wall-clock time is never ambiguous.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, time, timedelta
from zoneinfo import ZoneInfo

from recon.dates.calendar import TradingCalendar
from recon.model import Session, SettlementCycle
from recon.timeutil import to_datetime

DATE_LIB_VERSION = "dates-1.0.0"


@dataclass(frozen=True, slots=True)
class DateDerivation:
    trade_date: date
    clearing_date: date
    session: Session
    flags: tuple[str, ...]
    local_date: date
    local_time: time
    rule_version: str

    @property
    def is_anomaly(self) -> bool:
        return self.session in (Session.PAUSE_ANOMALY, Session.WEEKEND_ANOMALY, Session.UNKNOWN)


def derive_dates(
    exec_ts_utc: int,
    cal: TradingCalendar,
    *,
    venue: str | None = None,
    is_correction: bool = False,
) -> DateDerivation:
    local = to_datetime(exec_ts_utc, ZoneInfo(cal.timezone))
    x = local.date()
    t = local.time().replace(tzinfo=None)
    s = cal.sessions
    flags: list[str] = []
    version = f"{DATE_LIB_VERSION}+{cal.version}"

    def result(td: date, session: Session) -> DateDerivation:
        # Clearing business date == trade date under NSCC UTC 24x5 (ASSUMPTION A-03: verify FIX 715
        # semantics against current DTCC docs before binding match rules to it).
        return DateDerivation(td, td, session, tuple(flags), x, t, version)

    def non_session(provisional: date) -> DateDerivation:
        if not is_correction:
            flags.append("NON_SESSION_TIME")
        session = Session.WEEKEND_ANOMALY if x.weekday() >= 5 or _is_weekend_window(x, t, s.late_end) else Session.UNKNOWN
        return result(cal.next_trading_day_on_or_after(provisional), session)

    if t >= s.night_start:
        nxt = x + timedelta(days=1)
        if cal.overnight_runs_into(nxt):
            return result(nxt, Session.NIGHT)
        return non_session(nxt)

    if t >= s.late_end:  # [20:00, 21:00)
        follows_night = cal.overnight_runs_into(x + timedelta(days=1))
        if not follows_night or not cal.is_trading_day(x):
            return non_session(x + timedelta(days=1))
        if venue is not None and venue in cal.pause_late_print_venues:
            flags.append("PAUSE_LATE_PRINT_PERMITTED")
            return result(x, Session.LATE)
        flags.append("PAUSE_PROVISIONAL_TD")
        return result(x, Session.PAUSE_ANOMALY)

    if not cal.is_trading_day(x):
        return non_session(x)

    if t < s.night_end:
        if x in cal.overnight_closed:
            return non_session(x)
        return result(x, Session.NIGHT)
    if t < s.core_start:
        return result(x, Session.EARLY)
    early_close = x in cal.early_closes
    core_end = s.early_close_core_end if early_close else s.core_end
    if t < core_end:
        return result(x, Session.CORE)
    if early_close:
        flags.append("EARLY_CLOSE_DAY")
        if t >= s.early_close_extended_end:
            flags.append("AFTER_EARLY_CLOSE_EXTENDED_END")
    return result(x, Session.LATE)


def _is_weekend_window(x: date, t: time, late_end: time) -> bool:
    """Friday after the late session counts as the weekend gap."""
    return x.weekday() == 4 and t >= late_end


_CYCLE_DAYS = {SettlementCycle.T1: 1, SettlementCycle.T0: 0, SettlementCycle.CASH: 0}


def settle_date(trade_date: date, cycle: SettlementCycle, cal: TradingCalendar) -> date | None:
    """Derived settlement date; ``None`` for SELLER_OPT (must come from the source)."""
    n = _CYCLE_DAYS.get(cycle)
    if n is None:
        return None
    return cal.add_settlement_days(trade_date, n)
