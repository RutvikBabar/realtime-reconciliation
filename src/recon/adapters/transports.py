"""MVP transports: message queue (Kafka/Redpanda or in-memory bus) and file drop with completeness markers.

Transports return ``RawBatch``es plus an opaque commit token. The adapter persists the token only
after every event of the batch is on the staging log (at-least-once; downstream dedupes).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from recon.bus import Bus
from recon.db import Database

Clock = Callable[[], int]


@dataclass(frozen=True)
class RawBatch:
    batch_id: str
    payloads: list[bytes]
    received_ts_utc: int
    commit_token: str
    transport_meta: dict[str, Any] = field(default_factory=dict)
    completeness: dict[str, Any] | None = None  # file drop: {"record_count", "total_qty", "cutoff_ts_utc", "cycle"}
    file_name: str | None = None
    file_sha256: str | None = None


class Transport(Protocol):
    def connect(self) -> None: ...
    def disconnect(self) -> None: ...
    def fetch(self, checkpoint: str | None, max_items: int) -> list[RawBatch]: ...
    def committed(self, batch: RawBatch) -> None: ...


class QueueTransport:
    """Consumes a source topic (e.g. the OMS's Kafka topic, or a FIX drop-copy relay topic)."""

    def __init__(self, bus: Bus, topic: str, clock: Clock) -> None:
        self.bus, self.topic, self.clock = bus, topic, clock

    def connect(self) -> None:
        pass

    def disconnect(self) -> None:
        pass

    def fetch(self, checkpoint: str | None, max_items: int) -> list[RawBatch]:
        offsets: dict[str, int] = json.loads(checkpoint) if checkpoint else {}
        out = []
        for p in range(self.bus.partitions(self.topic)):
            start = offsets.get(str(p), 0)
            recs = self.bus.consume(self.topic, p, start, max_items)
            if not recs:
                continue
            end = recs[-1].offset + 1
            token = dict(offsets, **{str(p): end})
            offsets = token
            out.append(RawBatch(
                batch_id=f"{self.topic}-p{p}-{start:012d}-{end:012d}",
                payloads=[r.value for r in recs],
                received_ts_utc=self.clock(),
                commit_token=json.dumps(token, sort_keys=True),
                transport_meta={"topic": self.topic, "partition": p, "start_offset": start, "end_offset": end},
            ))
        return out

    def committed(self, batch: RawBatch) -> None:
        pass


class FileDropTransport:
    """Directory / SFTP-landing / MinIO-sync drop. A file is ready only when ``<name>.done`` exists.

    The ``.done`` marker is JSON: ``{"record_count", "total_qty", "cutoff_ts_utc", "cycle"}``. Files are
    deduplicated on SHA-256 (a re-dropped identical file is ignored, K-11/K-17).
    """

    def __init__(self, directory: str | Path, pattern: str, db: Database, source_id: str, clock: Clock,
                 require_marker: bool = True) -> None:
        self.dir = Path(directory)
        self.pattern = pattern
        self.db = db
        self.source_id = source_id
        self.clock = clock
        self.require_marker = require_marker
        self._seen: dict[tuple[str, int, int], str] = {}  # (name, size, mtime_ns) -> sha, avoids re-hashing

    def connect(self) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)

    def disconnect(self) -> None:
        pass

    def fetch(self, checkpoint: str | None, max_items: int) -> list[RawBatch]:
        out = []
        for f in sorted(self.dir.glob(self.pattern)):
            if f.name.endswith(".done"):
                continue
            marker = f.with_name(f.name + ".done")
            if self.require_marker and not marker.exists():
                continue  # still being written
            st = f.stat()
            sig = (f.name, st.st_size, st.st_mtime_ns)
            if sig in self._seen:
                continue
            raw = f.read_bytes()
            sha = hashlib.sha256(raw).hexdigest()
            if self.db.one("SELECT 1 AS x FROM processed_file WHERE source_id=? AND sha256=?", (self.source_id, sha)):
                continue
            completeness = json.loads(marker.read_text(encoding="utf-8")) if marker.exists() else None
            out.append(RawBatch(
                batch_id=f"{f.stem}-{sha[:12]}",
                payloads=[raw],
                received_ts_utc=self.clock(),
                commit_token=sha,
                transport_meta={"file": f.name, "sha256": sha},
                completeness=completeness,
                file_name=f.name,
                file_sha256=sha,
            ))
            if len(out) >= max_items:
                break
        return out

    def committed(self, batch: RawBatch) -> None:
        f = self.dir / (batch.file_name or "")
        if f.exists():
            st = f.stat()
            self._seen[(f.name, st.st_size, st.st_mtime_ns)] = batch.file_sha256 or ""
        self.db.execute(
            "INSERT INTO processed_file (source_id, sha256, file_name, raw_ref, record_count) VALUES (?,?,?,?,?) "
            "ON CONFLICT DO NOTHING",
            (self.source_id, batch.file_sha256, batch.file_name, batch.transport_meta.get("raw_ref", ""),
             (batch.completeness or {}).get("record_count", -1)),
        )
