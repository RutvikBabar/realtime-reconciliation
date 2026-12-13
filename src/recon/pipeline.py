"""Single-node pipeline wiring + deterministic simulation and archive replay drivers.

LIVE/SHADOW in production: each stage is its own process consuming the bus. Here the stages are
stepped in a fixed order (adapters -> enricher -> matcher -> break manager), which is how the demo,
the scenario tests and the replay-determinism gate run.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from recon.adapters.registry import build_adapters
from recon.adapters.transports import RawBatch
from recon.analytics import MemoryAnalytics
from recon.archive import LocalArchive
from recon.breaks.manager import BreakManager, CorrelationConfig
from recon.bus import BREAKS, ENRICHED_EXECUTION, STAGING_EXECUTION, InMemoryBus
from recon.config import MatchConfig, SeverityConfig, SourcesConfig
from recon.dates import load_calendar
from recon.db import Database
from recon.enrich.enricher import Enricher
from recon.enrich.refdata import RefData
from recon.match.matcher import Matcher, MemoryStateStore, StateStore
from recon.model import Mode
from recon.snapshot.service import SnapshotService
from recon.synth.generator import SyntheticDay


@dataclass
class SimClock:
    now: int = 0

    def __call__(self) -> int:
        return self.now


@dataclass
class PipelineConfig:
    root: Path
    workdir: Path
    run_id: str = "live-0001"
    mode_override: Mode | None = None
    enriched_partitions: int = 8
    db_url: str | None = None


class ReplayTransport:
    """Feeds archived batches back through an adapter in recorded ingest order."""

    def __init__(self) -> None:
        self.queue: list[RawBatch] = []

    def connect(self) -> None:
        pass

    def disconnect(self) -> None:
        pass

    def fetch(self, checkpoint: str | None, max_items: int) -> list[RawBatch]:
        out, self.queue = self.queue, []
        return out

    def committed(self, batch: RawBatch) -> None:
        pass


class Pipeline:
    def __init__(self, cfg: PipelineConfig, *, store: StateStore | None = None, replay: bool = False) -> None:
        self.cfg = cfg
        root = cfg.root
        cfg.workdir.mkdir(parents=True, exist_ok=True)
        self.clock = SimClock()
        self.cal = load_calendar(root / "config/calendar/us_equities.yaml")
        self.sources = SourcesConfig.load(root / "config/sources.yaml")
        self.match_cfg = MatchConfig.load(root / "config/match_pairs.yaml")
        self.severities = SeverityConfig.load(root / "config/severities.yaml")
        self.refdata = RefData.from_yaml(root / "config/refdata/symbology.yaml", root / "config/refdata/accounts.yaml")
        self.bus = InMemoryBus({STAGING_EXECUTION: 1, ENRICHED_EXECUTION: cfg.enriched_partitions, BREAKS: 4})
        self.archive = LocalArchive(cfg.workdir / "archive")
        self.db = Database(cfg.db_url or "sqlite://:memory:")
        self.analytics = MemoryAnalytics()
        self._seq = 0
        self.replay_transports = {sid: ReplayTransport() for sid in self.sources.sources} if replay else None
        self.adapters = build_adapters(
            self.sources, root / "mappings", bus=self.bus, db=self.db, archive=self.archive, clock=self.clock,
            run_id=cfg.run_id, mode_override=cfg.mode_override, base_dir=cfg.workdir, ingest_seq=self._next_seq,
            transports=self.replay_transports)  # type: ignore[arg-type]
        self.enricher = Enricher(self.bus, self.refdata, self.cal, self.sources, self.analytics)
        self.matcher = Matcher(self.bus, self.match_cfg, self.sources, self.analytics, store or MemoryStateStore())
        self.snapshots = SnapshotService(self.bus, self.db, self.analytics, self.match_cfg, self.cal,
                                         watermark=self.enricher.broadcast_watermark)
        self.correlation = CorrelationConfig.load(root / "config/correlation.yaml")
        self.break_manager = BreakManager(self.db, self.severities, self.correlation,
                                          account_root=self.refdata.root_account)

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def step(self) -> None:
        for a in self.adapters.values():
            a.poll()
        self.enricher.poll()
        self.matcher.poll()
        self.snapshots.poll()
        self.break_manager.poll(self.bus)

    def drop_dir(self, source_id: str) -> Path:
        t = self.sources.sources[source_id].transport
        p = Path(t["directory"])
        return p if p.is_absolute() else self.cfg.workdir / p

    def break_events(self) -> list[dict[str, Any]]:
        return [json.loads(r.value) for r in self.bus.iter_all(BREAKS)]


# ---------------------------------------------------------------------------------------------
@dataclass
class RunResult:
    pipeline: Pipeline
    steps: int = 0
    deliveries: int = 0
    notes: list[str] = field(default_factory=list)


def _buckets(day: SyntheticDay, bucket_ns: int) -> Iterator[tuple[int, list[Any]]]:
    cur: list[Any] = []
    cur_b: int | None = None
    for dl in day.deliveries:
        b = dl.arrival_ts // bucket_ns
        if cur_b is not None and b != cur_b:
            yield cur_b, cur
            cur = []
        cur_b = b
        cur.append(dl)
    if cur:
        yield cur_b or 0, cur


def simulate(day: SyntheticDay, pipe: Pipeline, *, bucket_ns: int = 1_000_000_000, on_step=None) -> RunResult:  # noqa: ANN001
    """Deliver the synthetic day's raw payloads in arrival order, stepping the pipeline once per bucket."""
    res = RunResult(pipe)
    for _, group in _buckets(day, bucket_ns):
        for dl in group:
            pipe.clock.now = dl.arrival_ts
            if dl.kind == "queue":
                pipe.bus.produce(dl.topic, dl.source_id, dl.payload)
            else:
                d = pipe.drop_dir(dl.source_id)
                d.mkdir(parents=True, exist_ok=True)
                (d / dl.file_name).write_bytes(dl.payload)
                (d / f"{dl.file_name}.done").write_text(json.dumps(dl.marker), encoding="utf-8")
            res.deliveries += 1
        pipe.step()
        res.steps += 1
        if on_step:
            on_step(pipe, res)
    return res


def replay_archive(archive_root: Path, pipe: Pipeline) -> RunResult:
    """Re-ingest every archived raw batch, in recorded ingest order, through ``pipe`` (mode=REPLAY).

    Archive objects are immutable and carry their receive timestamp, batch id and ingest sequence, so
    the replay reproduces the exact staging order -> identical enriched logs -> identical matches and
    breaks. Speed is irrelevant: nothing reads a wall clock.
    """
    assert pipe.replay_transports is not None, "construct Pipeline(..., replay=True)"
    src = LocalArchive(archive_root)
    batches = []
    for ref in src.list_refs():
        meta = src.meta(ref)
        batches.append((meta["ingest_seq"], meta["received_ts_utc"], ref, meta))
    batches.sort()
    res = RunResult(pipe)
    for _, received, ref, meta in batches:
        raw = src.get(ref)  # sha256-verified
        payloads = raw.split(b"\n") if meta.get("payload_count", 1) > 1 else [raw]
        pipe.clock.now = received
        pipe.replay_transports[meta["source_id"]].queue.append(RawBatch(
            batch_id=meta["batch_id"], payloads=payloads, received_ts_utc=received, commit_token="replay",
            transport_meta=dict(meta.get("transport") or {}), completeness=meta.get("completeness"),
            file_name=(meta.get("transport") or {}).get("file"), file_sha256=meta["sha256"]))
        pipe.adapters[meta["source_id"]].poll()
        res.deliveries += 1
        pipe.enricher.poll()
        pipe.matcher.poll()
        pipe.snapshots.poll()
        pipe.break_manager.poll(pipe.bus)
        res.steps += 1
    return res
