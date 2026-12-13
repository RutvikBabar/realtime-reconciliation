"""Streaming matcher: event-time grace, passes, cascades, aggregation, duplicates, snapshot/restore."""

from __future__ import annotations

from recon.match.partition import PartitionMatcher
from recon.model import Action, Session, Side
from tests.helpers import MIN, SEC, cfgs, ex, open_types, pm, raised, wm, wm_all

OB = "oms_main<->broker_gs_fix"
BC = "broker_gs_fix<->clearing_csv"


def feed(p: PartitionMatcher, *evs) -> PartitionMatcher:
    for e in evs:
        p.apply(e)
    return p


def test_id_match_is_clean_and_raises_nothing():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V1"), *wm_all(10 * MIN))
    assert p.stats["matched"] == 1
    assert [b for b in raised(p) if b[1] == OB] == []


def test_missing_raised_only_when_pair_watermark_passes_grace():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}))
    # OMS watermark races ahead, broker is quiet: pair watermark = min() holds the break back.
    p.apply(wm("oms_main", 60 * MIN))
    assert raised(p) == []
    p.apply(wm("broker_gs_fix", 2 * MIN))          # deadline = t0 + 2m; strictly-greater required
    assert raised(p) == []
    p.apply(wm("broker_gs_fix", 2 * MIN + 1))
    assert raised(p) == [("MISSING_EXTERNAL", OB)]


def test_no_wall_clock_dependency_heartbeat_driven():
    # Nothing happens without watermarks, no matter how much real time passes.
    p = feed(pm(), ex("broker_gs_fix", "V9"))
    assert raised(p) == []
    feed(p, *wm_all(16 * MIN))
    assert ("MISSING_INTERNAL", OB) in raised(p)
    assert ("MISSING_EXTERNAL", BC) in raised(p)


def test_late_arrival_auto_resolves():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), *wm_all(5 * MIN))
    assert open_types(p) == ["MISSING_EXTERNAL"]
    p.apply(ex("broker_gs_fix", "V1"))
    assert open_types(p) == []
    assert any(b.resolution == "AUTO_MATCHED_LATE" for b in p.breaks)


def test_attribute_mismatch_waits_for_grace_and_amend_fixes_it():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V1", qty="150"))
    p.apply(wm_all(1 * MIN)[0])
    assert raised(p) == []                                      # pending, inside grace
    p.apply(ex("broker_gs_fix", "V1", qty="100", action=Action.AMEND, version=2, src_ts=30 * SEC))
    feed(p, *wm_all(30 * MIN))
    assert open_types(p) == ["MISSING_EXTERNAL"]                # only BC (no clearing) remains
    assert all(t != "QTY_MISMATCH" for t, _ in raised(p))
    assert p.stats["superseded"] == 1


def test_late_amend_resolves_raised_mismatch():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V1", qty="150"),
             ex("clearing_csv", "V1", qty="100"), *wm_all(20 * MIN))
    assert sorted(t for t, _ in raised(p)) == ["QTY_MISMATCH", "QTY_MISMATCH"]
    p.apply(ex("broker_gs_fix", "V1", qty="100", action=Action.AMEND, version=2, src_ts=25 * MIN))
    assert open_types(p) == []


def test_cancel_rehydrates_surviving_leg_with_refreshed_grace():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V1"))
    p.apply(wm_all(1 * MIN)[0])
    p.apply(ex("broker_gs_fix", "V1", action=Action.CANCEL, version=2, src_ts=10 * MIN))
    assert p.stats["superseded"] == 1
    # Refreshed window: deadline is cancel time (10m) + grace (2m), not exec time + grace.
    feed(p, *wm_all(11 * MIN))
    assert ("MISSING_EXTERNAL", OB) not in raised(p)
    feed(p, *wm_all(12 * MIN + 1))
    assert ("MISSING_EXTERNAL", OB) in raised(p)


def test_cancel_of_both_legs_is_clean():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V1"),
             ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}, action=Action.CANCEL, version=2, src_ts=20 * SEC),
             ex("broker_gs_fix", "V1", action=Action.CANCEL, version=2, src_ts=25 * SEC), *wm_all(60 * MIN))
    assert open_types(p) == []


def test_amend_for_unknown_exec_is_inserted_and_stale_versions_dropped():
    p = feed(pm(), ex("broker_gs_fix", "V1", qty="200", action=Action.AMEND, version=5),
             ex("broker_gs_fix", "V1", qty="100", version=3))          # older NEW arriving late
    assert p.stats["stale"] == 1
    p.apply(ex("oms_main", "OX1", qty="200", alt={"broker_exec_id": "V1"}))
    assert p.stats["matched"] == 1


def test_redelivery_is_idempotent_but_conflicting_duplicate_breaks():
    e = ex("clearing_csv", "V1")
    p = feed(pm(), e, e)
    assert p.stats["redelivered"] == 1 and raised(p) == []
    p.apply(ex("clearing_csv", "V1", qty="107"))
    assert raised(p) == [("DUPLICATE", "clearing_csv")]


def test_aggregate_group_matches_allocations_against_fills():
    blk = {"avg_px_block_id": "B1"}
    p = feed(pm(),
             ex("broker_gs_fix", "V1", qty="300", price="10.00", alt=blk, account="ACC_OMNI"),
             ex("broker_gs_fix", "V2", qty="200", price="10.03", alt=blk, account="ACC_OMNI", t=5 * SEC),
             ex("oms_main", "OA1", qty="250", price="10.012", alt=blk, account="ACC006", t=10 * SEC))
    assert p.stats["matched"] == 0
    p.apply(ex("oms_main", "OA2", qty="250", price="10.012", alt=blk, account="ACC007", t=10 * SEC))
    assert p.stats["matched"] == 1                         # VWAP 10.012 == round(5006/500, 4)
    feed(p, *wm_all(30 * MIN, sources=("oms_main", "broker_gs_fix")))
    assert [t for t, s in raised(p) if s == OB] == []


def test_aggregate_short_allocation_raises_single_break():
    blk = {"avg_px_block_id": "B2"}
    p = feed(pm(),
             *[ex("broker_gs_fix", f"V{i}", qty="100", alt=blk, account="ACC_OMNI", t=i * SEC) for i in range(5)],
             ex("oms_main", "OA1", qty="400", alt=blk, account="ACC006", t=10 * SEC),
             *wm_all(30 * MIN, sources=("oms_main", "broker_gs_fix")))
    ob = [t for t, s in raised(p) if s == OB]
    assert ob == ["AGGREGATE_QTY_MISMATCH"]                  # one break, not five MISSING_*


def test_fractional_fills_aggregate_to_whole_share_block():
    blk = {"avg_px_block_id": "F1"}
    p = feed(pm(), ex("broker_gs_fix", "V1", qty="3", alt=blk, account="ACC008"),
             *[ex("oms_main", f"OF{i}", qty=q, alt=blk, account="ACC008") for i, q in enumerate(["1.25", "0.5", "1.25"])])
    assert p.stats["matched"] == 1


def test_natural_key_pass_respects_time_window_and_price():
    p = feed(pm(), ex("oms_main", "OX1", account="ACC004"),
             ex("pb_json", "PB1", account="ACC004", t=3 * SEC))   # outside 2s window
    assert p.stats["matched"] == 0
    p.apply(ex("pb_json", "PB2", account="ACC004", t=1 * SEC))
    assert p.stats["matched"] == 1


def test_pair_filter_excludes_out_of_scope_accounts():
    p = feed(pm(), ex("oms_main", "OX1", account="ACC001", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V1"),
             *wm_all(60 * MIN))
    assert not any(s == "oms_main<->pb_json" for _, s in raised(p))


def test_source_level_breaks_and_correction():
    p = feed(pm(), ex("broker_gs_fix", "V1", flags=("SOURCE_TD_DISAGREES",)),
             ex("oms_main", "OX2", session=Session.PAUSE_ANOMALY, flags=("PAUSE_PROVISIONAL_TD",)))
    assert sorted(t for t, _ in raised(p)) == ["SESSION_ANOMALY", "TRADE_DATE_MISMATCH"]
    p.apply(ex("broker_gs_fix", "V1", action=Action.AMEND, version=2))
    assert "TRADE_DATE_MISMATCH" not in open_types(p)


def test_side_mismatch():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}),
             ex("broker_gs_fix", "V1", side=Side.SELL), *wm_all(5 * MIN, sources=("oms_main", "broker_gs_fix")))
    assert ("SIDE_MISMATCH", OB) in raised(p)


def test_eviction_bounds_state():
    p = feed(pm(), ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), *wm_all(5 * 60 * MIN))
    assert p.open_item_count() == 0                      # evicted after allowed_lateness (4h)
    assert ("oms_main", "OX1") not in p.execs


def test_snapshot_restore_is_byte_identical_and_continues_identically():
    m, s = cfgs()
    evs1 = [ex("oms_main", "OX1", alt={"broker_exec_id": "V1"}), ex("broker_gs_fix", "V2", qty="50"),
            ex("broker_gs_fix", "V1", qty="150"), *wm_all(1 * MIN)]
    evs2 = [ex("broker_gs_fix", "V1", qty="100", action=Action.AMEND, version=2, src_ts=90 * SEC), *wm_all(30 * MIN)]
    a = feed(pm(), *evs1)
    snap = a.snapshot()
    b = PartitionMatcher.restore(snap, m, s)
    assert b.snapshot() == snap
    feed(a, *evs2)
    feed(b, *evs2)
    assert a.snapshot() == b.snapshot()
    assert a.out[-len(b.out):] == b.out
