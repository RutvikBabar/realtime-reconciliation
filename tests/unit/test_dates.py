"""Mandatory 23/5 boundary test matrix (plan §5.2) + calendar/settlement/property tests."""

from __future__ import annotations

from datetime import date

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from recon.dates import derive_dates, settle_date
from recon.dates.calendar import CalendarExpiredError
from recon.model import Session, SettlementCycle
from recon.timeutil import NS_PER_MS, parse_iso
from tests.conftest import et_ns

D = date

# (label, ET timestamp ns, expected trade date, expected session, expected flags subset)
MATRIX = [
    ("tue 20:59:59.999 pause", et_ns(2026, 12, 15, 20, 59, 59, 999000), D(2026, 12, 15), Session.PAUSE_ANOMALY, {"PAUSE_PROVISIONAL_TD"}),
    ("tue 20:59:59.999999999", et_ns(2026, 12, 15, 21, 0) - 1, D(2026, 12, 15), Session.PAUSE_ANOMALY, {"PAUSE_PROVISIONAL_TD"}),
    ("tue 21:00:00.000 rollover", et_ns(2026, 12, 15, 21, 0), D(2026, 12, 16), Session.NIGHT, set()),
    ("tue 23:59:59.999999999", et_ns(2026, 12, 16, 0, 0) - 1, D(2026, 12, 16), Session.NIGHT, set()),
    ("wed 00:00:00.000 midnight", et_ns(2026, 12, 16, 0, 0), D(2026, 12, 16), Session.NIGHT, set()),
    ("wed 03:59:59.999", et_ns(2026, 12, 16, 3, 59, 59, 999000), D(2026, 12, 16), Session.NIGHT, set()),
    ("wed 04:00:00.000", et_ns(2026, 12, 16, 4, 0), D(2026, 12, 16), Session.EARLY, set()),
    ("wed 09:29:59", et_ns(2026, 12, 16, 9, 29, 59), D(2026, 12, 16), Session.EARLY, set()),
    ("wed 09:30:00", et_ns(2026, 12, 16, 9, 30), D(2026, 12, 16), Session.CORE, set()),
    ("wed 16:00:00", et_ns(2026, 12, 16, 16, 0), D(2026, 12, 16), Session.LATE, set()),
    ("wed 19:59:59.999999999", et_ns(2026, 12, 16, 20, 0) - 1, D(2026, 12, 16), Session.LATE, set()),
    ("sun 21:00 open", et_ns(2026, 12, 13, 21, 0), D(2026, 12, 14), Session.NIGHT, set()),
    ("sun 20:59:59 pre-open", et_ns(2026, 12, 13, 20, 59, 59), D(2026, 12, 14), Session.WEEKEND_ANOMALY, {"NON_SESSION_TIME"}),
    ("fri 19:59:59", et_ns(2026, 12, 18, 19, 59, 59), D(2026, 12, 18), Session.LATE, set()),
    ("fri 20:00:01 weekend", et_ns(2026, 12, 18, 20, 0, 1), D(2026, 12, 21), Session.WEEKEND_ANOMALY, {"NON_SESSION_TIME"}),
    ("fri 21:00 no session", et_ns(2026, 12, 18, 21, 0), D(2026, 12, 21), Session.WEEKEND_ANOMALY, {"NON_SESSION_TIME"}),
    ("sat noon", et_ns(2026, 12, 19, 12, 0), D(2026, 12, 21), Session.WEEKEND_ANOMALY, {"NON_SESSION_TIME"}),
    # Early close (Christmas Eve 2026, Thursday): core ends 13:00, extended ends 17:00
    ("xmas eve 12:59", et_ns(2026, 12, 24, 12, 59), D(2026, 12, 24), Session.CORE, set()),
    ("xmas eve 13:00", et_ns(2026, 12, 24, 13, 0), D(2026, 12, 24), Session.LATE, {"EARLY_CLOSE_DAY"}),
    ("xmas eve 17:30", et_ns(2026, 12, 24, 17, 30), D(2026, 12, 24), Session.LATE, {"AFTER_EARLY_CLOSE_EXTENDED_END"}),
    ("xmas eve 21:00 -> holiday next day", et_ns(2026, 12, 24, 21, 0), D(2026, 12, 28), Session.UNKNOWN, {"NON_SESSION_TIME"}),
    ("xmas eve 20:30 no night follows", et_ns(2026, 12, 24, 20, 30), D(2026, 12, 28), Session.UNKNOWN, {"NON_SESSION_TIME"}),
    # Monday holiday (MLK 2027): Sunday-night open is skipped, Monday night trades for Tuesday
    ("sun before MLK 21:00", et_ns(2027, 1, 17, 21, 0), D(2027, 1, 19), Session.WEEKEND_ANOMALY, {"NON_SESSION_TIME"}),
    ("MLK day 10:00", et_ns(2027, 1, 18, 10, 0), D(2027, 1, 19), Session.UNKNOWN, {"NON_SESSION_TIME"}),
    ("MLK day 21:00", et_ns(2027, 1, 18, 21, 0), D(2027, 1, 19), Session.NIGHT, set()),
    # Friday holiday (Good Friday 2027): Thursday night does not trade into a holiday
    ("thu before good friday 21:00", et_ns(2027, 3, 25, 21, 0), D(2027, 3, 29), Session.UNKNOWN, {"NON_SESSION_TIME"}),
    # Thanksgiving 2026: Wednesday night skipped; Thursday night trades for the early-close Friday
    ("wed before thanksgiving 21:00", et_ns(2026, 11, 25, 21, 0), D(2026, 11, 27), Session.UNKNOWN, {"NON_SESSION_TIME"}),
    ("thanksgiving 21:00", et_ns(2026, 11, 26, 21, 0), D(2026, 11, 27), Session.NIGHT, set()),
]


@pytest.mark.parametrize(("label", "ts", "td", "session", "flags"), MATRIX, ids=[m[0] for m in MATRIX])
def test_boundary_matrix(cal, label, ts, td, session, flags):
    r = derive_dates(ts, cal)
    assert r.trade_date == td, label
    assert r.session == session, label
    assert flags <= set(r.flags), (label, r.flags)
    assert r.clearing_date == r.trade_date
    assert r.rule_version.endswith(cal.version)


class TestDst:
    """US DST flips at 02:00 local on Sunday -- outside every 23/5 session. The UTC instant of the
    Sunday 21:00 open moves by an hour; a hard-coded UTC rollover (e.g. 01:00Z) would be wrong half the year."""

    def test_sunday_open_utc_shifts_after_fall_back(self, cal):
        # Oct 25 2026 (EDT, UTC-4): 21:00 ET == 01:00Z Monday
        assert derive_dates(parse_iso("2026-10-26T01:00:00Z"), cal).session == Session.NIGHT
        # Nov 1 2026 (EST, UTC-5): 01:00Z Monday is only 20:00 ET Sunday -> not yet open
        r = derive_dates(parse_iso("2026-11-02T01:00:00Z"), cal)
        assert r.session == Session.WEEKEND_ANOMALY
        assert derive_dates(parse_iso("2026-11-02T01:59:59.999999999Z"), cal).session == Session.WEEKEND_ANOMALY
        r = derive_dates(parse_iso("2026-11-02T02:00:00Z"), cal)
        assert (r.session, r.trade_date) == (Session.NIGHT, D(2026, 11, 2))

    def test_sunday_open_utc_shifts_after_spring_forward(self, cal):
        # Mar 1 2026 (EST): 21:00 ET == 02:00Z; Mar 8 2026 (EDT): 21:00 ET == 01:00Z
        assert derive_dates(parse_iso("2026-03-02T01:30:00Z"), cal).session == Session.WEEKEND_ANOMALY
        assert derive_dates(parse_iso("2026-03-09T01:30:00Z"), cal).session == Session.NIGHT

    @pytest.mark.parametrize("fold", [0, 1])
    def test_repeated_hour_is_off_session(self, cal, fold):
        # 01:30 ET on Nov 1 2026 happens twice; both are Sunday morning -> weekend, never mis-dated
        r = derive_dates(et_ns(2026, 11, 1, 1, 30, fold=fold), cal)
        assert r.session == Session.WEEKEND_ANOMALY
        assert r.trade_date == D(2026, 11, 2)

    def test_night_session_spanning_monday_dst_week(self, cal):
        # Monday Nov 2 2026 22:00 EST -> trade date Tuesday
        r = derive_dates(et_ns(2026, 11, 2, 22, 0), cal)
        assert (r.session, r.trade_date) == (Session.NIGHT, D(2026, 11, 3))


def test_pause_late_print_venue_gets_same_day(cal):
    from dataclasses import replace

    c = replace(cal, pause_late_print_venues=frozenset({"XNAS"}))
    r = derive_dates(et_ns(2026, 12, 15, 20, 30), c, venue="XNAS")
    assert (r.session, r.trade_date) == (Session.LATE, D(2026, 12, 15))
    assert "PAUSE_LATE_PRINT_PERMITTED" in r.flags


def test_correction_suppresses_non_session_flag(cal):
    r = derive_dates(et_ns(2026, 12, 19, 12, 0), cal, is_correction=True)
    assert "NON_SESSION_TIME" not in r.flags


def test_calendar_expiry_refuses_to_guess(cal):
    with pytest.raises(CalendarExpiredError):
        derive_dates(et_ns(2028, 1, 3, 10, 0), cal)


class TestSettlement:
    @pytest.mark.parametrize(
        ("td", "sd"),
        [
            (D(2026, 12, 16), D(2026, 12, 17)),
            (D(2026, 12, 18), D(2026, 12, 21)),   # Fri -> Mon
            (D(2026, 12, 24), D(2026, 12, 28)),   # over Christmas
            (D(2026, 10, 9), D(2026, 10, 13)),    # Columbus Day: trading day, not a settlement day
            (D(2026, 10, 12), D(2026, 10, 13)),   # trade ON Columbus Day
            (D(2026, 11, 10), D(2026, 11, 12)),   # Veterans Day Wed
        ],
    )
    def test_t_plus_1(self, cal, td, sd):
        assert settle_date(td, SettlementCycle.T1, cal) == sd

    def test_t0_on_settlement_holiday_rolls(self, cal):
        assert settle_date(D(2026, 10, 12), SettlementCycle.T0, cal) == D(2026, 10, 13)

    def test_seller_option_needs_source(self, cal):
        assert settle_date(D(2026, 12, 16), SettlementCycle.SELLER_OPT, cal) is None

    def test_night_trade_settles_off_derived_trade_date(self, cal):
        r = derive_dates(et_ns(2026, 12, 15, 21, 5), cal)
        assert settle_date(r.trade_date, SettlementCycle.T1, cal) == D(2026, 12, 17)


_START = et_ns(2026, 1, 5, 0, 0)
_END = et_ns(2027, 12, 20, 0, 0)


@settings(max_examples=400, deadline=None)
@given(st.integers(min_value=_START, max_value=_END))
def test_property_trade_date_is_trading_day_and_near(cal, ts):
    r = derive_dates(ts, cal)
    assert cal.is_trading_day(r.trade_date)
    assert 0 <= (r.trade_date - r.local_date).days <= 6


@settings(max_examples=400, deadline=None)
@given(st.integers(min_value=_START, max_value=_END), st.integers(min_value=0, max_value=72 * 3600 * 1000))
def test_property_trade_date_monotonic_in_time(cal, ts, delta_ms):
    a = derive_dates(ts, cal)
    b = derive_dates(ts + delta_ms * NS_PER_MS, cal) if ts + delta_ms * NS_PER_MS <= _END else a
    assert a.trade_date <= b.trade_date


def test_property_pure_and_deterministic(cal):
    ts = et_ns(2026, 12, 15, 21, 0)
    assert derive_dates(ts, cal) == derive_dates(ts, cal)
