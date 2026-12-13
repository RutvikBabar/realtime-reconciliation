"""Message-log abstraction (Section 4).

``InMemoryBus`` / ``FileLogBus`` are deterministic partitioned logs used by tests, demos and replay.
``KafkaBus`` (Redpanda/Kafka) is the production implementation behind the same interface.

Topics (see docs/architecture.md for the deviations from plan v2.0):
  staging.execution   key = source_id         (per-source ordering keeps HEARTBEATs in-band)
  enriched.execution  key = figi              (+ WATERMARK markers broadcast to every partition)
  breaks              key = break_id
  control             file cutoff markers, pause/rollover signals
  dlq.<stage>         failed events + reason
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from recon.ids import stable_hash

STAGING_EXECUTION = "staging.execution"
ENRICHED_EXECUTION = "enriched.execution"
BREAKS = "breaks"
CONTROL = "control"
MATCH_RESULTS = "match.results"


def dlq(stage: str) -> str:
    return f"dlq.{stage}"


@dataclass(frozen=True, slots=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: str
    value: bytes


class Bus(Protocol):
    def partitions(self, topic: str) -> int: ...
    def produce(self, topic: str, key: str, value: bytes) -> Record: ...
    def produce_to(self, topic: str, partition: int, key: str, value: bytes) -> Record: ...
    def consume(self, topic: str, partition: int, offset: int, max_records: int = 10_000) -> list[Record]: ...
    def end_offset(self, topic: str, partition: int) -> int: ...


def partition_for(key: str, n: int) -> int:
    return stable_hash(key) % n


class InMemoryBus:
    def __init__(self, partitions: dict[str, int] | None = None, default_partitions: int = 1) -> None:
        self._cfg = dict(partitions or {})
        self._default = default_partitions
        self._logs: dict[str, list[list[Record]]] = {}

    def _log(self, topic: str) -> list[list[Record]]:
        if topic not in self._logs:
            self._logs[topic] = [[] for _ in range(self._cfg.get(topic, self._default))]
        return self._logs[topic]

    def partitions(self, topic: str) -> int:
        return len(self._log(topic))

    def produce(self, topic: str, key: str, value: bytes) -> Record:
        return self.produce_to(topic, partition_for(key, self.partitions(topic)), key, value)

    def produce_to(self, topic: str, partition: int, key: str, value: bytes) -> Record:
        part = self._log(topic)[partition]
        rec = Record(topic, partition, len(part), key, value)
        part.append(rec)
        self._on_append(rec)
        return rec

    def broadcast(self, topic: str, key: str, value: bytes) -> list[Record]:
        return [self.produce_to(topic, p, key, value) for p in range(self.partitions(topic))]

    def consume(self, topic: str, partition: int, offset: int, max_records: int = 10_000) -> list[Record]:
        return self._log(topic)[partition][offset : offset + max_records]

    def end_offset(self, topic: str, partition: int) -> int:
        return len(self._log(topic)[partition])

    def iter_all(self, topic: str) -> Iterator[Record]:
        for part in self._log(topic):
            yield from part

    def topics(self) -> list[str]:
        return sorted(self._logs)

    def _on_append(self, rec: Record) -> None:  # hook for FileLogBus
        pass


class FileLogBus(InMemoryBus):
    """Append-only JSONL segment per topic-partition. Re-opening reloads the log: this is the
    'replay from the recorded log' boundary that makes 100x replays byte-identical."""

    def __init__(self, root: str | Path, partitions: dict[str, int] | None = None, default_partitions: int = 1) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        meta_path = self.root / "_partitions.json"
        if meta_path.exists():  # the recorded topology wins: re-partitioning would reorder replay
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            partitions, default_partitions = meta["topics"], meta["default"]
        else:
            meta_path.write_text(json.dumps({"topics": partitions or {}, "default": default_partitions}), encoding="utf-8")
        super().__init__(partitions, default_partitions)
        self._loading = False
        self._reload()

    def _path(self, topic: str, partition: int) -> Path:
        return self.root / topic / f"{partition:04d}.jsonl"

    def _reload(self) -> None:
        self._loading = True
        try:
            for tdir in sorted(p for p in self.root.iterdir() if p.is_dir()):
                for f in sorted(tdir.glob("*.jsonl")):
                    pidx = int(f.stem)
                    with open(f, encoding="utf-8") as fh:
                        for line in fh:
                            row = json.loads(line)
                            super().produce_to(tdir.name, pidx, row["k"], row["v"].encode("utf-8"))
        finally:
            self._loading = False

    def _on_append(self, rec: Record) -> None:
        if self._loading:
            return
        path = self._path(rec.topic, rec.partition)
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"k": rec.key, "v": rec.value.decode("utf-8")}, separators=(",", ":")) + "\n")
            fh.flush()
            os.fsync(fh.fileno())


class KafkaBus:  # pragma: no cover - exercised only with docker compose (pytest -m infra)
    """Redpanda/Kafka implementation. Idempotent producer, manual offset management (checkpoints
    live in Postgres next to the state they protect, not in consumer-group commits)."""

    def __init__(self, bootstrap: str, partitions: dict[str, int]) -> None:
        from confluent_kafka import Consumer, Producer, TopicPartition  # type: ignore[import-not-found]

        self._TopicPartition = TopicPartition
        self._cfg = partitions
        self._producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True, "acks": "all",
                                   "linger.ms": 5, "compression.type": "zstd"})
        self._consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "recon-manual",
                                   "enable.auto.commit": False, "auto.offset.reset": "earliest"})

    def partitions(self, topic: str) -> int:
        return self._cfg[topic]

    def produce(self, topic: str, key: str, value: bytes) -> Record:
        return self.produce_to(topic, partition_for(key, self.partitions(topic)), key, value)

    def produce_to(self, topic: str, partition: int, key: str, value: bytes) -> Record:
        out: dict[str, int] = {}

        def cb(err, msg):  # noqa: ANN001
            if err:
                raise RuntimeError(err)
            out["offset"] = msg.offset()

        self._producer.produce(topic, value=value, key=key.encode(), partition=partition, on_delivery=cb)
        self._producer.flush()
        return Record(topic, partition, out.get("offset", -1), key, value)

    def consume(self, topic: str, partition: int, offset: int, max_records: int = 10_000) -> list[Record]:
        self._consumer.assign([self._TopicPartition(topic, partition, offset)])
        msgs = self._consumer.consume(num_messages=max_records, timeout=0.5)
        return [Record(topic, m.partition(), m.offset(), (m.key() or b"").decode(), m.value())
                for m in msgs if m.error() is None]

    def end_offset(self, topic: str, partition: int) -> int:
        _, high = self._consumer.get_watermark_offsets(self._TopicPartition(topic, partition))
        return high
