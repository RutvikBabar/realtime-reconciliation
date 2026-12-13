"""recon CLI: generate | demo | replay | bench | api"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from recon.archive import remove_dev_workdir
from recon.model import Mode


def _root() -> Path:
    here = Path.cwd()
    for p in (here, *here.parents):
        if (p / "config" / "sources.yaml").exists():
            return p
    raise SystemExit("run from inside the repository (config/sources.yaml not found)")


def cmd_generate(a: argparse.Namespace) -> int:
    from recon.dates import load_calendar
    from recon.synth.generator import GenConfig, generate

    root = _root()
    cal = load_calendar(root / "config/calendar/us_equities.yaml")
    day = generate(GenConfig(seed=a.seed, n_execs=a.execs), cal, root)
    day.write(a.out)
    print(f"wrote {len(day.truth)} truth executions, {len(day.deliveries)} raw deliveries, "
          f"{len(day.expected)} labeled breaks -> {a.out}")
    return 0


def cmd_demo(a: argparse.Namespace) -> int:
    from recon.metrics import collect, render_prometheus
    from recon.pipeline import Pipeline, PipelineConfig, simulate
    from recon.synth.generator import GenConfig, generate
    from recon.synth.score import score

    root = _root()
    work = Path(a.workdir)
    if work.exists() and a.fresh:
        remove_dev_workdir(work)
    db_url = f"sqlite://{(work / 'recon.sqlite').as_posix()}"
    work.mkdir(parents=True, exist_ok=True)
    pipe = Pipeline(PipelineConfig(root, work, db_url=db_url))
    day = generate(GenConfig(seed=a.seed, n_execs=a.execs), pipe.cal, root)
    t = time.perf_counter()
    res = simulate(day, pipe, bucket_ns=a.bucket_s * 1_000_000_000)
    el = time.perf_counter() - t
    s = score(day, pipe.break_events())
    report = {
        "wall_seconds": round(el, 2), "deliveries": res.deliveries, "steps": res.steps,
        "score": s.as_dict(), "snapshot_cycles": [r.as_dict() for r in pipe.snapshots.reports],
        "workflow": pipe.break_manager.summary(day.session_end + 3_600_000_000_000),
        "incidents": pipe.db.query("SELECT root_cause, count(*) AS n FROM break_incident GROUP BY root_cause"),
        "matcher": pipe.matcher.stats(),
    }
    (work / "report.json").write_text(json.dumps(report, indent=1, default=str), encoding="utf-8")
    (work / "metrics.prom").write_text(render_prometheus(collect(pipe)), encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("wall_seconds", "deliveries")} | {
        "precision": s.precision, "recall": s.recall, "false_break_rate": s.false_break_rate,
        "late_auto_resolved": f"{s.late_auto_resolved}/{s.late_total}",
        "incidents": report["incidents"]}, indent=1))
    print(f"report: {work / 'report.json'}  metrics: {work / 'metrics.prom'}  db: {db_url}")
    return 0 if s.recall >= 0.99 and s.false_break_rate < 0.01 else 1


def cmd_replay(a: argparse.Namespace) -> int:
    from recon.pipeline import Pipeline, PipelineConfig, replay_archive
    from recon.synth.score import final_open

    root = _root()
    out = Path(a.workdir)
    remove_dev_workdir(out)
    pipe = Pipeline(PipelineConfig(root, out, run_id=a.run_id, mode_override=Mode.REPLAY), replay=True)
    t = time.perf_counter()
    res = replay_archive(Path(a.archive), pipe)
    print(json.dumps({"batches": res.deliveries, "wall_seconds": round(time.perf_counter() - t, 2),
                      "normalized_digest": pipe.matcher.normalized_digest(),
                      "open_breaks": len(final_open(pipe.break_events())),
                      "oltp_rows_written": pipe.db.one("SELECT count(*) AS n FROM break_case")["n"]}, indent=1))
    return 0


def cmd_bench(a: argparse.Namespace) -> int:
    from tools.bench import main as bench_main

    return bench_main(["--execs", str(a.execs), "--out", a.out])


def cmd_api(a: argparse.Namespace) -> int:  # pragma: no cover - interactive
    import uvicorn  # type: ignore[import-not-found]

    from recon.breaks.api import create_app
    from recon.breaks.manager import BreakManager, CorrelationConfig
    from recon.config import SeverityConfig
    from recon.db import Database

    root = _root()
    bm = BreakManager(Database(a.db), SeverityConfig.load(root / "config/severities.yaml"),
                      CorrelationConfig.load(root / "config/correlation.yaml"))
    uvicorn.run(create_app(bm), host=a.host, port=a.port)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="recon")
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate", help="write a synthetic 23/5 day (truth, raw deliveries, labels)")
    g.add_argument("--out", default="var/synthetic")
    g.add_argument("--seed", type=int, default=7)
    g.add_argument("--execs", type=int, default=1500)
    g.set_defaults(fn=cmd_generate)
    d = sub.add_parser("demo", help="replay a synthetic 23-hour day through the whole pipeline and score it")
    d.add_argument("--workdir", default="var/demo")
    d.add_argument("--seed", type=int, default=7)
    d.add_argument("--execs", type=int, default=1500)
    d.add_argument("--bucket-s", type=int, default=1, help="micro-batch width in event-time seconds")
    d.add_argument("--fresh", action="store_true", default=True)
    d.set_defaults(fn=cmd_demo)
    r = sub.add_parser("replay", help="re-ingest a raw archive with mode=REPLAY (no alerts, no OLTP writes)")
    r.add_argument("--archive", default="var/demo/archive")
    r.add_argument("--workdir", default="var/replay")
    r.add_argument("--run-id", default="replay-0001")
    r.set_defaults(fn=cmd_replay)
    b = sub.add_parser("bench", help="throughput / latency / snapshot benchmarks -> docs/benchmark-report.md")
    b.add_argument("--execs", type=int, default=20000)
    b.add_argument("--out", default="docs/benchmark-report.md")
    b.set_defaults(fn=cmd_bench)
    s = sub.add_parser("api", help="serve the Break REST API")
    s.add_argument("--db", default="sqlite://var/demo/recon.sqlite")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s.set_defaults(fn=cmd_api)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
