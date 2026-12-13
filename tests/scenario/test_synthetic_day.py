"""Scenario, replay-determinism and chaos tests over a full synthetic 23-hour day.

Release gates (plan §12.2): recall >= 99%, false-break rate < 1%, replay determinism = 100%.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import replace
from pathlib import Path

import pytest

from recon.match.matcher import Matcher, MemoryStateStore
from recon.model import Mode
from recon.pipeline import Pipeline, PipelineConfig, replay_archive, simulate
from recon.synth.generator import GenConfig, generate
from recon.synth.score import final_open, score
from recon.timeutil import NS_PER_HOUR, NS_PER_MIN
from tests.helpers import ROOT

pytestmark = pytest.mark.slow
GEN = GenConfig(seed=11, n_execs=700, n_avgpx_blocks=10, n_fractional_blocks=8)


def _run(tmp: Path, day=None, **kw) -> tuple[Pipeline, object]:
    pipe = Pipeline(PipelineConfig(ROOT, tmp, **kw))
    day = day or generate(GEN, pipe.cal, ROOT)
    simulate(day, pipe)
    return pipe, day


@pytest.fixture(scope="module")
def live(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("live")
    pipe, day = _run(tmp)
    return pipe, day, tmp


def test_release_gates(live):
    pipe, day, _ = live
    s = score(day, pipe.break_events())
    assert s.recall >= 0.99, s.missed
    assert s.false_break_rate < 0.01, s.false_breaks
    assert s.late_auto_resolved == s.late_total > 0


def test_every_injected_break_class_is_exercised(live):
    _, day, _ = live
    types = {e.break_type for e in day.expected}
    assert {"MISSING_EXTERNAL", "MISSING_INTERNAL", "QTY_MISMATCH", "PRICE_MISMATCH", "DUPLICATE",
            "SESSION_ANOMALY"} <= types


def test_snapshot_drift_report_accounts_for_every_discrepancy(live):
    pipe, _, _ = live
    reps = pipe.snapshots.reports
    assert len(reps) == len(GEN.clearing_cycles_local)
    assert all(r.unaccounted == 0 and not r.stream_drift for r in reps)
    assert sum(r.accounted for r in reps) > 0
    # near-cutoff lags never page anyone and never stay open
    still_open = [e for e in final_open(pipe.break_events()).values() if e["break_type"] == "TIMING_DIFFERENCE"]
    assert still_open == []


def test_workflow_state_matches_stream(live):
    pipe, _, _ = live
    open_stream = {k for k, e in final_open(pipe.break_events()).items() if e["mode"] == "LIVE"}
    open_oltp = {r["break_id"] for r in pipe.break_manager.open_breaks()}
    assert open_oltp == open_stream
    # SHADOW source (pb_json) breaks never reach OLTP or alerting
    assert not any("pb_json" in (r["pair_id"] or "") for r in pipe.db.query("SELECT pair_id FROM break_case"))
    assert pipe.break_manager.skipped_non_live > 0


def test_archive_replay_is_byte_identical(live, tmp_path):
    pipe, _, tmp = live
    rp = Pipeline(PipelineConfig(ROOT, tmp_path / "replay", run_id="replay-0001", mode_override=Mode.REPLAY), replay=True)
    replay_archive(tmp / "archive", rp)
    assert rp.matcher.normalized_digest() == pipe.matcher.normalized_digest()
    # replay never pollutes OLTP workflow state or alerting (K-36)
    assert rp.db.query("SELECT count(*) AS n FROM break_case")[0]["n"] == 0
    assert rp.break_manager.alerts == []
    live_ids = set(final_open(pipe.break_events()))
    replay_ids = set(final_open(rp.break_events()))
    assert live_ids == replay_ids


def test_matcher_kill_and_restore_mid_day(live, tmp_path):
    _, day, _ = live
    pipe = Pipeline(PipelineConfig(ROOT, tmp_path / "chaos"))
    store = MemoryStateStore()
    pipe.matcher = Matcher(pipe.bus, pipe.match_cfg, pipe.sources, pipe.analytics, store)
    state = {"n": 0}

    def chaos(p, res):
        state["n"] += 1
        if state["n"] == 1500:
            p.matcher.checkpoint()
        if state["n"] == 1800:  # crash 300 steps after the checkpoint: those outputs get re-emitted
            p.matcher = Matcher(p.bus, p.match_cfg, p.sources, p.analytics, store)

    simulate(day, pipe, on_step=chaos)
    s = score(day, pipe.break_events())
    assert s.recall >= 0.99 and s.false_break_rate < 0.01


def test_heartbeat_stall_delays_but_never_falsifies(live, tmp_path):
    _, day, _ = live
    start = day.session_start + 6 * NS_PER_HOUR
    stalled = [d for d in day.deliveries if not (d.source_id == "broker_gs_fix" and b"\x0135=0\x01" in d.payload
                                                 and start <= d.arrival_ts < start + NS_PER_HOUR)]
    pipe, _ = _run(tmp_path, replace(day, deliveries=stalled))
    s = score(day, pipe.break_events())
    assert s.recall >= 0.99 and s.false_break_rate < 0.01


def test_late_clearing_file_raises_source_late_without_break_storm(live, tmp_path):
    _, day, _ = live
    moved = []
    for d in day.deliveries:
        if d.source_id == "clearing_csv" and d.file_name and d.file_name.endswith("_c04.csv"):
            d = replace(d, arrival_ts=d.arrival_ts + 2 * NS_PER_HOUR)
        moved.append(d)
    moved.sort()
    pipe, _ = _run(tmp_path, replace(day, deliveries=moved))
    events = pipe.break_events()
    late = [e for e in events if e["break_type"] == "SOURCE_LATE"]
    assert [e["kind"] for e in late] == ["RAISED", "RESOLVED"]
    s = score(day, events)
    assert s.false_break_rate < 0.01, s.false_breaks
    assert s.recall >= 0.99


def test_corrupt_clearing_file_is_quarantined(live, tmp_path):
    _, day, _ = live
    out = []
    for d in day.deliveries:
        if d.file_name and d.file_name.endswith("_c02.csv"):
            d = replace(d, payload=b"\n".join(d.payload.split(b"\n")[:-3]) + b"\n")  # truncated transfer
        out.append(d)
    pipe, _ = _run(tmp_path, replace(day, deliveries=out))
    assert pipe.adapters["clearing_csv"].health().quarantined_files == 1
    dlq = [json.loads(r.value) for r in pipe.bus.iter_all("dlq.adapter")]
    assert any("QUARANTINED" in x["reason"] for x in dlq)


def test_generator_is_deterministic():
    from recon.dates import load_calendar

    cal = load_calendar(ROOT / "config/calendar/us_equities.yaml")
    a, b = generate(GEN, cal, ROOT), generate(GEN, cal, ROOT)
    assert [(d.arrival_ts, d.payload) for d in a.deliveries] == [(d.arrival_ts, d.payload) for d in b.deliveries]
    assert NS_PER_MIN  # keep import
    shutil.rmtree  # noqa: B018
