"""Benchmarks -> docs/benchmark-report.md (plan §13 Phase 7, §17).

Measures, on this machine, single process:
  A. end-to-end: raw delivery -> archive -> staging -> enriched -> match -> breaks, 1s micro-batches
     (per-step wall latency is an upper bound on "delivery -> match attempt" latency)
  B. core: enricher + matcher over a pre-staged log (sustained throughput of the hot path)
  C. snapshot: 1M-execution bi-temporal reconcile
  D. quality: precision / recall / false-break rate / late auto-resolution at the same volume
"""

from __future__ import annotations

import argparse
import platform
import statistics
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))] if xs else 0.0


def bench_end_to_end(execs: int, work: Path) -> dict:
    from recon.archive import remove_dev_workdir
    from recon.bus import STAGING_EXECUTION
    from recon.pipeline import Pipeline, PipelineConfig, simulate
    from recon.synth.generator import GenConfig, generate
    from recon.synth.score import score

    remove_dev_workdir(work)
    pipe = Pipeline(PipelineConfig(ROOT, work))
    day = generate(GenConfig(seed=3, n_execs=execs, n_avgpx_blocks=execs // 75, n_fractional_blocks=execs // 100),
                   pipe.cal, ROOT)
    step_ms: list[float] = []
    last = [time.perf_counter()]

    def on_step(_p, _r):  # noqa: ANN001
        now = time.perf_counter()
        step_ms.append((now - last[0]) * 1000)
        last[0] = now

    t = time.perf_counter()
    res = simulate(day, pipe, on_step=on_step)
    wall = time.perf_counter() - t
    staged = pipe.bus.end_offset(STAGING_EXECUTION, 0)
    n_exec = sum(a.health().events_emitted for a in pipe.adapters.values())
    s = score(day, pipe.break_events())
    return {"execs_truth": len(day.truth), "raw_deliveries": res.deliveries, "staging_events": staged,
            "execution_events": n_exec, "wall_s": wall, "exec_events_per_s": n_exec / wall,
            "all_events_per_s": staged / wall, "step_p50_ms": pct(step_ms, 50), "step_p99_ms": pct(step_ms, 99),
            "step_max_ms": max(step_ms), "steps": res.steps, "score": s, "pipe": pipe}


def bench_core(pipe) -> dict:  # noqa: ANN001
    """Re-run enricher + matcher over the already-staged log (no I/O, no adapters)."""
    from recon.analytics import MemoryAnalytics
    from recon.bus import BREAKS, ENRICHED_EXECUTION, STAGING_EXECUTION, InMemoryBus
    from recon.enrich.enricher import Enricher
    from recon.match.matcher import Matcher

    bus = InMemoryBus({STAGING_EXECUTION: 1, ENRICHED_EXECUTION: 8, BREAKS: 4})
    for r in pipe.bus.iter_all(STAGING_EXECUTION):
        bus.produce(STAGING_EXECUTION, r.key, r.value)
    n = bus.end_offset(STAGING_EXECUTION, 0)
    n_exec = sum(1 for r in bus.iter_all(STAGING_EXECUTION) if b'"entity_type":"EXECUTION"' in r.value)
    an = MemoryAnalytics()
    enr = Enricher(bus, pipe.refdata, pipe.cal, pipe.sources, an)
    t = time.perf_counter()
    enr.poll()
    t_enr = time.perf_counter() - t
    m = Matcher(bus, pipe.match_cfg, pipe.sources, an)
    n_enriched = sum(bus.end_offset(ENRICHED_EXECUTION, p) for p in range(8))
    t = time.perf_counter()
    m.poll()
    t_match = time.perf_counter() - t
    return {"staging_events": n, "enricher_s": t_enr, "enricher_events_per_s": n / t_enr,
            "enriched_records": n_enriched, "matcher_s": t_match, "matcher_records_per_s": n_enriched / t_match,
            "core_events_per_s": n / (t_enr + t_match), "executions": n_exec,
            "core_executions_per_s": n_exec / (t_enr + t_match)}


def bench_snapshot(n: int = 1_000_000) -> dict:
    from recon.db import Database
    from recon.snapshot.reconciler import SnapshotReconciler
    from datetime import date

    c = 1_797_462_000_000_000_000

    def row(i: int, src: str) -> dict:
        return {"exec_id": f"E{i}", "exec_ts_utc": c - 3_600_000_000_000 - i, "record_version": 1, "action": "NEW",
                "qty": "100", "price": "10", "side": "BUY", "derived_trade_date": "2026-12-16",
                "derived_settle_date": "2026-12-17", "figi": "F", "canonical_account_id": "A", "event_id": "e"}

    stream = [row(i, "s") for i in range(n)]
    file_ = [row(i, "f") for i in range(n) if i % 1000]
    rec = SnapshotReconciler(Database(), buffer_ns=900_000_000_000, emit=lambda be: None)
    t = time.perf_counter()
    rep = rec.reconcile_cycle(run_id="b", mode="LIVE", pair_id="P", stream_source="s", file_source="f", cycle="c",
                              trade_date=date(2026, 12, 16), cutoff_ts_utc=c, stream_rows=stream, file_rows=file_,
                              stream_raw_ids=set(), open_stream_break_legs={("s", f"E{i}") for i in range(0, n, 1000)})
    return {"executions": n, "seconds": time.perf_counter() - t, "matched": rep.matched,
            "missing_external": len(rep.missing_external), "unaccounted": rep.unaccounted}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--execs", type=int, default=20000)
    ap.add_argument("--out", default=str(ROOT / "docs" / "benchmark-report.md"))
    a = ap.parse_args(argv)
    e2e = bench_end_to_end(a.execs, ROOT / "var" / "bench")
    core = bench_core(e2e["pipe"])
    snap = bench_snapshot()
    s = e2e["score"]
    md = f"""# Benchmark report

Generated by `python tools/bench.py --execs {a.execs}` on {platform.platform()}, Python {platform.python_version()},
{platform.processor() or 'unknown CPU'}. Single process, in-memory bus, local-disk raw archive with fsync,
SQLite OLTP. Numbers are from this machine and this run, not a promise.

## A. End-to-end (raw delivery -> archive -> staging -> enriched -> match -> breaks -> workflow)

| Metric | Value |
|---|---|
| Truth executions | {e2e['execs_truth']:,} |
| Raw deliveries (incl. heartbeats, files) | {e2e['raw_deliveries']:,} |
| Staging events (executions + heartbeats) | {e2e['staging_events']:,} |
| Wall time | {e2e['wall_s']:.1f} s |
| Execution events / s | {e2e['exec_events_per_s']:,.0f} |
| All staging events / s | {e2e['all_events_per_s']:,.0f} |
| Pipeline step latency p50 / p99 / max (1 s micro-batch) | {e2e['step_p50_ms']:.1f} / {e2e['step_p99_ms']:.1f} / {e2e['step_max_ms']:.1f} ms |

A delivered record is enriched and offered to the matcher within the step that ingests it, so the step
latency bounds *delivery -> match attempt* wall latency (target p99 < 2 s + 5 s). The end-to-end rate here is
dominated by the durable raw archive: one fsync'd object per adapter micro-batch (raw-first, zero data loss).

## B. Core hot path (enricher + streaming matcher, pre-staged log, no I/O)

| Stage | Records | Seconds | Records / s |
|---|---|---|---|
| Enricher | {core['staging_events']:,} | {core['enricher_s']:.2f} | {core['enricher_events_per_s']:,.0f} |
| Matcher (8 partitions, incl. broadcast watermarks) | {core['enriched_records']:,} | {core['matcher_s']:.2f} | {core['matcher_records_per_s']:,.0f} |
| Combined (per staging event) | {core['staging_events']:,} | {core['enricher_s'] + core['matcher_s']:.2f} | {core['core_events_per_s']:,.0f} |
| **Combined (per execution)** | {core['executions']:,} | {core['enricher_s'] + core['matcher_s']:.2f} | **{core['core_executions_per_s']:,.0f}** |

Read the per-execution row. A synthetic day carries a fixed ~7k heartbeats (30 s cadence per source)
whatever the trading volume, and heartbeats are cheap, so a per-staging-event rate *rises* at low volume
and *falls* as volume grows without any per-item cost change. Per-execution cost is flat across volumes.

## C. Bi-temporal snapshot reconcile

| Executions | Seconds | Matched | Missing | Unaccounted |
|---|---|---|---|---|
| {snap['executions']:,} | {snap['seconds']:.1f} | {snap['matched']:,} | {snap['missing_external']:,} | {snap['unaccounted']} |

Target: 1M executions < 10 min.

## D. Detection quality (same run as A)

| Metric | Value | Gate |
|---|---|---|
| Labeled breaks | {s.expected} | |
| Precision | {s.precision:.4f} | |
| Recall | {s.recall:.4f} | >= 0.99 |
| False-break rate (per truth execution) | {s.false_break_rate:.4%} | < 1% |
| Late arrivals auto-resolved (AUTO_MATCHED_LATE) | {s.late_auto_resolved}/{s.late_total} | all |

Replay determinism (archive -> REPLAY, normalized digest equality) is asserted by
`tests/scenario/test_synthetic_day.py::test_archive_replay_is_byte_identical`.
"""
    Path(a.out).write_text(md, encoding="utf-8")
    print(md)
    return 0


if __name__ == "__main__":
    sys.exit(main())
