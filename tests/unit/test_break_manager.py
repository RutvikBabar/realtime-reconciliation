from __future__ import annotations

import pytest

from recon.breaks.events import BreakEvent, Leg
from recon.breaks.manager import BreakManager, CorrelationConfig, FourEyesError, TransitionError
from recon.config import SeverityConfig
from recon.db import Database
from tests.helpers import ROOT

OB, BC = "oms_main<->broker_gs_fix", "broker_gs_fix<->clearing_csv"


@pytest.fixture
def bm() -> BreakManager:
    roots = {"ACC006": "ACC_OMNI", "ACC007": "ACC_OMNI"}
    return BreakManager(Database(), SeverityConfig.load(ROOT / "config/severities.yaml"),
                        CorrelationConfig.load(ROOT / "config/correlation.yaml"),
                        account_root=lambda a: roots.get(a, a))


def raised(bid="b1", bt="MISSING_EXTERNAL", scope=OB, mode="LIVE", ts=100, legs=(("oms_main", "OX1"),),
           qty="100", notional="1000", acct="ACC001"):
    return BreakEvent("RAISED", bid, bt, scope, "r", mode, ts, figi="F1", canonical_account_id=acct,
                      trade_date="2026-12-16", qty=qty, notional=notional,
                      legs=tuple(Leg(s, e, 1, "ev") for s, e in legs))


def resolved(bid="b1", ts=200, res="AUTO_MATCHED_LATE", bt="MISSING_EXTERNAL"):
    return BreakEvent("RESOLVED", bid, bt, OB, "r", "LIVE", ts, resolution=res)


def state(bm, bid="b1"):
    return bm.db.one("SELECT * FROM break_case WHERE break_id=?", (bid,))


def test_lifecycle_and_immutable_audit(bm):
    bm.apply(raised())
    assert state(bm)["state"] == "OPEN"
    bm.assign("b1", "alice", 110)
    bm.investigate("b1", "alice", 120)
    bm.apply(resolved(ts=130))
    bm.close("b1", "alice", 140)
    trail = [(r["from_state"], r["to_state"]) for r in bm.db.query("SELECT * FROM break_audit ORDER BY audit_id")]
    assert trail == [(None, "DETECTED"), ("DETECTED", "OPEN"), ("OPEN", "ASSIGNED"), ("ASSIGNED", "INVESTIGATING"),
                     ("INVESTIGATING", "RESOLVED"), ("RESOLVED", "CLOSED")]
    assert "INVESTIGATING,RESOLVED" in bm.export_audit_csv()


def test_illegal_transition_rejected(bm):
    bm.apply(raised())
    with pytest.raises(TransitionError):
        bm.close("b1", "alice", 1)


def test_idempotent_consumption(bm):
    bm.apply(raised())
    bm.apply(raised())
    bm.apply(resolved())
    bm.apply(resolved())
    assert len(bm.db.query("SELECT * FROM break_audit")) == 3
    assert len(bm.alerts) == 1


def test_reraise_after_resolution_reopens(bm):
    bm.apply(raised())
    bm.apply(resolved())
    bm.apply(raised(ts=300))
    assert state(bm)["state"] == "OPEN"
    assert [r["to_state"] for r in bm.db.query("SELECT to_state FROM break_audit ORDER BY audit_id")][-2:] == ["REOPENED", "OPEN"]


@pytest.mark.parametrize("mode", ["SHADOW", "REPLAY"])
def test_non_live_never_touches_oltp_or_alerts(bm, mode):
    bm.apply(raised(mode=mode))
    assert state(bm) is None and bm.alerts == []
    assert bm.skipped_non_live == 1


def test_four_eyes_manual_resolution(bm):
    bm.apply(raised())
    rid = bm.request_manual_resolution("b1", "alice", "booked late by desk")
    with pytest.raises(FourEyesError):
        bm.approve(rid, "alice", 500)
    bm.approve(rid, "bob", 500)
    assert state(bm)["state"] == "RESOLVED" and state(bm)["resolution"] == "MANUAL"


def test_severity_escalates_with_notional(bm):
    bm.apply(raised(notional="25000000"))
    assert state(bm)["severity"] == "CRIT"


def test_correlation_broker_did_not_report(bm):
    bm.apply(raised("b1", "MISSING_EXTERNAL", OB, legs=(("oms_main", "OX1"),)))
    bm.apply(raised("b2", "MISSING_INTERNAL", BC, legs=(("clearing_csv", "V1"),)))
    inc = {state(bm, b)["incident_id"] for b in ("b1", "b2")}
    assert len(inc) == 1
    root = bm.db.one("SELECT root_cause FROM break_incident WHERE incident_id=?", (inc.pop(),))["root_cause"]
    assert root == "BROKER_DID_NOT_REPORT"


def test_correlation_by_shared_leg_even_when_qty_differs(bm):
    bm.apply(raised("b1", "QTY_MISMATCH", OB, legs=(("oms_main", "OX1"), ("broker_gs_fix", "V1")), qty="100"))
    bm.apply(raised("b2", "QTY_MISMATCH", BC, legs=(("broker_gs_fix", "V1"), ("clearing_csv", "V1")), qty="200"))
    inc = state(bm, "b1")["incident_id"]
    assert inc == state(bm, "b2")["incident_id"]
    assert bm.db.one("SELECT root_cause FROM break_incident")["root_cause"] == "BROKER_DATA_ERROR"


def test_clearing_submission_gap_is_standalone_incident(bm):
    bm.apply(raised("b1", "MISSING_EXTERNAL", BC, legs=(("broker_gs_fix", "V1"),)))
    assert bm.db.one("SELECT root_cause FROM break_incident")["root_cause"] == "CLEARING_SUBMISSION_GAP"


def test_omnibus_sleeves_correlate_with_parent(bm):
    bm.apply(raised("b1", "MISSING_INTERNAL", OB, acct="ACC006", legs=(("broker_gs_fix", "V1"),)))
    bm.apply(raised("b2", "MISSING_INTERNAL", "oms_main<->pb_json", acct="ACC_OMNI", legs=(("pb_json", "P1"),)))
    assert state(bm, "b1")["incident_id"] == state(bm, "b2")["incident_id"]


def test_source_late_suppresses_child_missing_alerts(bm):
    bm.apply(BreakEvent("RAISED", "late1", "SOURCE_LATE", "clearing_csv", "r", "LIVE", 50))
    bm.apply(raised("b9", "MISSING_EXTERNAL", BC))
    assert [a.break_id for a in bm.alerts] == ["late1"]          # child is suppressed, not paged
    assert state(bm, "b9")["incident_id"] == "sla:late1"


def test_summary_age_buckets(bm):
    bm.apply(raised())
    s = bm.summary(now_event_ts=100 + 10 * 60 * 1_000_000_000)
    assert s["by_state"] == {"OPEN": 1} and s["age_buckets"] == {"5-30m": 1}
