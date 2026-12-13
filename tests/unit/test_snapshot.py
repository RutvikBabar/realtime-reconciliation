from __future__ import annotations

import time
from datetime import date
from decimal import Decimal

import pytest

from recon.db import Database
from recon.snapshot.reconciler import SnapshotReconciler, latest
from recon.snapshot.rollforward import cash_roll_forward, roll_forward
from recon.timeutil import NS_PER_MIN

C = 1_797_462_000_000_000_000
TD = date(2026, 12, 16)


def row(eid, ts, *, src="broker_gs_fix", v=1, action="NEW", qty="100", price="10", side="BUY", td="2026-12-16",
        acct="ACC001", sd="2026-12-17"):
    return {"exec_id": eid, "exec_ts_utc": ts, "record_version": v, "action": action, "qty": qty, "price": price,
            "side": side, "derived_trade_date": td, "derived_settle_date": sd, "figi": "F1",
            "canonical_account_id": acct, "event_id": "e", "source_id": src}


def rec():
    out = []
    return SnapshotReconciler(Database(), buffer_ns=15 * NS_PER_MIN, emit=out.append), out


def run(r, *, stream, file, cycle="c01", cutoff=C, raw=frozenset(), legs=frozenset(), final=False):
    return r.reconcile_cycle(run_id="r", mode="LIVE", pair_id="P", stream_source="broker_gs_fix",
                             file_source="clearing_csv", cycle=cycle, trade_date=TD, cutoff_ts_utc=cutoff,
                             stream_rows=stream, file_rows=file, stream_raw_ids=set(raw),
                             open_stream_break_legs=set(legs), final=final)


def test_argmax_dedup_and_cancel_drop():
    rows = [row("A", 1), row("A", 1, v=2, qty="50"), row("B", 1), row("B", 1, v=2, action="CANCEL")]
    out = latest(rows)
    assert set(out) == {"A"} and out["A"]["qty"] == "50"


def test_bitemporal_cutoff_excludes_later_stream_executions():
    r, _ = rec()
    rep = run(r, stream=[row("A", C - 60 * NS_PER_MIN), row("LATER", C + 1)], file=[row("A", C - 60 * NS_PER_MIN)])
    assert rep.matched == 1 and rep.stream_totals.count == 1 and not rep.missing_external


def test_near_cutoff_is_timing_difference_then_resolves_next_cycle():
    r, out = rec()
    rep = run(r, stream=[row("A", C - 5 * NS_PER_MIN)], file=[])
    assert rep.timing_difference == ["A"] and rep.missing_external == []
    rep2 = run(r, stream=[row("A", C - 5 * NS_PER_MIN)], file=[row("A", C - 5 * NS_PER_MIN, src="clearing_csv")],
               cycle="c02", cutoff=C + 180 * NS_PER_MIN)
    assert rep2.timing_resolved == ["A"]
    assert [e.kind for e in out] == ["RAISED", "RESOLVED"]


def test_carried_item_still_absent_escalates_and_is_accounted():
    r, out = rec()
    run(r, stream=[row("A", C - 5 * NS_PER_MIN)], file=[])
    rep = run(r, stream=[row("A", C - 5 * NS_PER_MIN)], file=[], cycle="c02", cutoff=C + 180 * NS_PER_MIN,
              legs={("broker_gs_fix", "A")})
    assert rep.missing_external == ["A"] and rep.accounted == 1 and rep.unaccounted == 0
    assert out[-1].resolution == "ESCALATED"


def test_unaccounted_discrepancy_is_stream_drift():
    r, out = rec()
    rep = run(r, stream=[row("A", C - 60 * NS_PER_MIN)], file=[])
    assert rep.unaccounted == 1 and out[-1].break_type == "STREAM_DRIFT"


def test_file_only_in_raw_index_is_stream_drift():
    r, _ = rec()
    rep = run(r, stream=[], file=[row("Z", C - 60 * NS_PER_MIN, src="clearing_csv")], raw={"Z"})
    assert rep.stream_drift == ["Z"] and rep.missing_internal == []


def test_control_totals():
    r, _ = rec()
    rep = run(r, stream=[row("A", 1, qty="100", price="10"), row("B", 2, qty="5", price="2")],
              file=[row("A", 1, qty="100", price="10")])
    assert rep.stream_totals.as_dict()["qty"] == "105" and rep.file_totals.count == 1


@pytest.mark.slow
def test_one_million_executions_under_ten_minutes():
    n = 1_000_000
    stream = [row(f"E{i}", C - 3_600_000_000_000 - i) for i in range(n)]
    file_ = [row(f"E{i}", C - 3_600_000_000_000 - i, src="clearing_csv") for i in range(n) if i % 1000]
    r, _ = rec()
    t = time.perf_counter()
    rep = run(r, stream=stream, file=file_, legs={("broker_gs_fix", f"E{i}") for i in range(0, n, 1000)})
    elapsed = time.perf_counter() - t
    assert rep.matched == n - n // 1000 and rep.unaccounted == 0
    assert elapsed < 600, elapsed
    print(f"\n1M-execution snapshot reconcile: {elapsed:.1f}s")


class TestRollForward:
    K = ("ACC001", "F1")

    def test_clean_td_and_sd(self):
        ex = [row("A", 1, qty="100", side="BUY", td="2026-12-16", sd="2026-12-17"),
              row("B", 1, qty="30", side="SELL", td="2026-12-15", sd="2026-12-16")]
        out = roll_forward(business_date="2026-12-16", sod={self.K: (Decimal(500), Decimal(530))},
                           eod_reported={self.K: (Decimal(600), Decimal(500))}, executions=ex)
        assert out == []

    def test_settlement_fail_shows_on_sd_only(self):
        ex = [row("B", 1, qty="30", side="SELL", td="2026-12-15", sd="2026-12-16")]
        out = roll_forward(business_date="2026-12-16", sod={self.K: (Decimal(470), Decimal(500))},
                           eod_reported={self.K: (Decimal(470), Decimal(500))}, executions=ex)
        assert [(b.basis, b.diff) for b in out] == [("SD", Decimal(30))]

    def test_corporate_action(self):
        out = roll_forward(business_date="2026-12-16", sod={self.K: (Decimal(100), Decimal(100))},
                           eod_reported={self.K: (Decimal(200), Decimal(100))}, executions=[],
                           corp_actions={self.K: Decimal(100)})
        assert out == []

    def test_cash(self):
        ex = [row("A", 1, qty="100", price="10", side="BUY", sd="2026-12-16")]
        assert cash_roll_forward(business_date="2026-12-16", sod_cash={"ACC001": Decimal(5000)},
                                 eod_reported={"ACC001": Decimal(4000)}, executions=ex) == {}
        assert cash_roll_forward(business_date="2026-12-16", sod_cash={"ACC001": Decimal(5000)},
                                 eod_reported={"ACC001": Decimal(4500)}, executions=ex) == {"ACC001": Decimal(500)}
