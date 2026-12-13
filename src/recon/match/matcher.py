"""Streaming matcher service: owns N partitions of enriched.execution.

Checkpointing: each partition's canonical snapshot (state + consumed offset) is written to a
``StateStore`` (embedded RocksDB in production, snapshotted to MinIO; a directory or memory in dev).
Restore = load snapshot, resume from its offset. Because the snapshot includes the offset and the
partition is a pure function of its log, kill/restart produces the same outputs as an uninterrupted
run (asserted in tests/chaos).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Protocol

from recon.analytics import AnalyticsSink
from recon.bus import BREAKS, ENRICHED_EXECUTION, MATCH_RESULTS, Bus
from recon.config import MatchConfig, SourcesConfig
from recon.match.partition import PartitionMatcher
from recon.model import Event


class StateStore(Protocol):
    def put(self, key: str, value: bytes) -> None: ...
    def get(self, key: str) -> bytes | None: ...


class MemoryStateStore:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    def put(self, key: str, value: bytes) -> None:
        self.data[key] = value

    def get(self, key: str) -> bytes | None:
        return self.data.get(key)


class FileStateStore:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def put(self, key: str, value: bytes) -> None:
        tmp = self.root / f"{key}.tmp"
        tmp.write_bytes(value)
        tmp.replace(self.root / key)

    def get(self, key: str) -> bytes | None:
        p = self.root / key
        return p.read_bytes() if p.exists() else None


class RocksStateStore:  # pragma: no cover - optional dependency (pip install .[infra])
    def __init__(self, path: str | Path) -> None:
        from rocksdict import Rdict  # type: ignore[import-not-found]

        self.db = Rdict(str(path))

    def put(self, key: str, value: bytes) -> None:
        self.db[key] = value

    def get(self, key: str) -> bytes | None:
        return self.db.get(key)


class Matcher:
    def __init__(self, bus: Bus, match_cfg: MatchConfig, sources: SourcesConfig, analytics: AnalyticsSink,
                 store: StateStore | None = None, *, publish: bool = True) -> None:
        self.bus = bus
        self.match_cfg = match_cfg
        self.sources = sources
        self.analytics = analytics
        self.store = store or MemoryStateStore()
        self.publish = publish
        n = bus.partitions(ENRICHED_EXECUTION)
        self.parts: list[PartitionMatcher] = []
        for p in range(n):
            snap = self.store.get(f"matcher-p{p:04d}")
            self.parts.append(PartitionMatcher.restore(snap, match_cfg, sources) if snap
                              else PartitionMatcher(p, match_cfg, sources))
        self._emitted = [len(pm.out) for pm in self.parts]
        self._rows = [len(pm.match_rows) for pm in self.parts]
        self._breaks = [len(pm.breaks) for pm in self.parts]

    def poll(self, max_records: int = 100_000) -> int:
        n = 0
        for pm in self.parts:
            recs = self.bus.consume(ENRICHED_EXECUTION, pm.partition, pm.offset, max_records)
            for r in recs:
                raw = json.loads(r.value)
                if raw["entity_type"] == "WATERMARK":
                    p = raw["payload"]
                    pm.apply_watermark(raw["run_id"], raw["mode"], p["source_id"], int(p["watermark_utc"]))
                else:
                    pm.apply(Event.from_json(r.value))
                pm.offset = r.offset + 1
                n += 1
            self._drain(pm)
        self.analytics.flush()
        return n

    def _drain(self, pm: PartitionMatcher) -> None:
        i = pm.partition
        for be in pm.breaks[self._breaks[i]:]:
            if self.publish:
                self.bus.produce(BREAKS, be.break_id, be.to_json().encode())
            self.analytics.insert("break_event", {"run_id": be.run_id, "mode": be.mode, "kind": be.kind,
                                                  "break_id": be.break_id, "break_type": be.break_type,
                                                  "scope": be.scope, "event_ts": be.event_ts,
                                                  "resolution": be.resolution, "figi": be.figi,
                                                  "legs": [[l.source_id, l.exec_id] for l in be.legs]})
        for row in pm.match_rows[self._rows[i]:]:
            self.analytics.insert("match_result", row)
            if self.publish:
                self.bus.produce(MATCH_RESULTS, row["match_id"], repr(sorted(row.items())).encode())
        self._breaks[i], self._rows[i], self._emitted[i] = len(pm.breaks), len(pm.match_rows), len(pm.out)
        # bound memory: outputs already handed off are only needed for the digest
        pm.breaks.clear()
        pm.match_rows.clear()
        self._breaks[i] = self._rows[i] = 0

    def checkpoint(self) -> None:
        for pm in self.parts:
            self.store.put(f"matcher-p{pm.partition:04d}", pm.snapshot())

    def digest(self) -> str:
        """SHA-256 over every partition's ordered output stream + final state: the replay-identity proof."""
        h = hashlib.sha256()
        for pm in self.parts:
            for line in pm.out:
                h.update(line.encode())
                h.update(b"\n")
            h.update(pm.snapshot())
        return h.hexdigest()

    def normalized_digest(self) -> str:
        """Digest with run_id/mode stripped: a REPLAY run must equal the LIVE run byte-for-byte otherwise."""
        h = hashlib.sha256()

        def strip(o):  # noqa: ANN001, ANN202
            if isinstance(o, dict):
                return {k: strip(v) for k, v in o.items() if k not in ("run_id", "mode", "offset")}
            if isinstance(o, list):
                return [strip(v) for v in o]
            return o

        for pm in self.parts:
            for line in pm.out:
                h.update(json.dumps(strip(json.loads(line)), sort_keys=True, separators=(",", ":")).encode())
                h.update(b"\n")
            h.update(json.dumps(strip(json.loads(pm.snapshot())), sort_keys=True, separators=(",", ":")).encode())
        return h.hexdigest()

    def open_items(self) -> int:
        return sum(pm.open_item_count() for pm in self.parts)

    def stats(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for pm in self.parts:
            for k, v in pm.stats.items():
                out[k] = out.get(k, 0) + v
        return out
