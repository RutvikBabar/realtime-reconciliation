"""The generic stateless adapter (plan §3.1).

One class serves every source: the source-specific parts are the transport, the parser (by format)
and the YAML mapping spec. Onboarding a new source = a new mappings/<id>.yaml + a sources.yaml entry.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

from recon.adapters.mapping import MappingError, MappingSpec
from recon.adapters.parsers import ParseError, get_parser
from recon.adapters.transports import Clock, RawBatch, Transport
from recon.adapters.validate import ValidationError, validate_event
from recon.archive import RawArchive
from recon.bus import CONTROL, STAGING_EXECUTION, Bus, dlq
from recon.config import SourceConfig
from recon.db import Database
from recon.ids import deterministic_ulid
from recon.model import Action, EntityType, Event, Execution, Heartbeat, Mode
from recon.timeutil import NS_PER_MS


@dataclass
class AdapterHealth:
    source_id: str
    last_seen_ingest_ts: int | None = None
    last_source_ts: int | None = None
    events_emitted: int = 0
    heartbeats_emitted: int = 0
    dlq_count: int = 0
    quarantined_files: int = 0
    batches: int = 0
    max_ingest_lag_ns: int = 0
    errors: list[str] = field(default_factory=list)


class Adapter:
    def __init__(
        self,
        cfg: SourceConfig,
        spec: MappingSpec,
        transport: Transport,
        archive: RawArchive,
        bus: Bus,
        db: Database,
        *,
        run_id: str,
        mode: Mode | None = None,
        clock: Clock,
        ingest_seq: Callable[[], int] | None = None,
    ) -> None:
        if spec.source_id != cfg.source_id:
            raise ValueError(f"mapping {spec.source_id} != source {cfg.source_id}")
        self.cfg = cfg
        self.spec = spec
        self.transport = transport
        self.archive = archive
        self.bus = bus
        self.db = db
        self.run_id = run_id
        self.mode = mode or Mode(cfg.mode)
        self.clock = clock
        self._ingest_seq = ingest_seq or (lambda: 0)
        self.parser = get_parser(spec.fmt)
        self._health = AdapterHealth(cfg.source_id)
        self._connected = False

    # ---- contract -----------------------------------------------------------------------------
    def describe(self) -> dict[str, Any]:
        return {
            "source_id": self.cfg.source_id,
            "source_type": self.spec.source_type.value,
            "format": self.spec.fmt,
            "transport": self.cfg.transport.get("kind"),
            "timezone": self.spec.timezone,
            "mapping_version": self.spec.mapping_version,
            "mode": self.mode.value,
            "sla": [w.label for w in self.cfg.sla],
        }

    def connect(self) -> None:
        self.transport.connect()
        self._connected = True

    def disconnect(self) -> None:
        self.transport.disconnect()
        self._connected = False

    def health(self) -> AdapterHealth:
        return self._health

    def _ckpt_key(self) -> str:
        return f"{self.run_id}:transport"

    def checkpoint(self, batch: RawBatch) -> None:
        self.db.set_checkpoint(self.cfg.source_id, self._ckpt_key(), batch.commit_token)
        self.transport.committed(batch)

    def fetch(self, max_items: int = 5_000) -> list[RawBatch]:
        return self.transport.fetch(self.db.get_checkpoint(self.cfg.source_id, self._ckpt_key()), max_items)

    def archive_batch(self, batch: RawBatch) -> str:
        raw = b"\n".join(batch.payloads) if len(batch.payloads) > 1 else batch.payloads[0]
        obj = self.archive.put(self.cfg.source_id, batch.batch_id, raw, batch.received_ts_utc,
                               {"transport": batch.transport_meta, "mapping_version": self.spec.mapping_version,
                                "ingest_batch_id": batch.batch_id, "payload_count": len(batch.payloads),
                                "completeness": batch.completeness, "ingest_seq": self._ingest_seq()})
        batch.transport_meta["raw_ref"] = obj.raw_ref
        return obj.raw_ref

    def parse(self, payload: bytes) -> list[dict[str, Any]]:
        return self.parser(payload)

    def emit_heartbeat(self, source_clock_utc: int, reason: str, raw_ref: str) -> None:
        ev = Event(
            event_id=deterministic_ulid(source_clock_utc // NS_PER_MS, self.cfg.source_id, raw_ref, "hb", reason),
            run_id=self.run_id, mode=self.mode, source_id=self.cfg.source_id,
            source_type=self.spec.source_type, entity_type=EntityType.HEARTBEAT, record_version=1,
            action=Action.SNAPSHOT, payload=Heartbeat(source_clock_utc), raw_ref=raw_ref,
            ingest_ts_utc=self.clock(), source_ts_utc=source_clock_utc, mapping_version=self.spec.mapping_version,
        )
        self._emit(ev)
        self._health.heartbeats_emitted += 1

    # ---- main loop ----------------------------------------------------------------------------
    def poll(self, max_items: int = 5_000) -> int:
        """Process every ready batch once. Returns number of events emitted."""
        if not self._connected:
            self.connect()
        emitted = 0
        for batch in self.fetch(max_items):
            emitted += self._process_batch(batch)
            self.checkpoint(batch)  # only after every event is on the log
            self._health.batches += 1
        return emitted

    def _process_batch(self, batch: RawBatch) -> int:
        base_ref = self.archive_batch(batch)  # raw first, always
        events: list[Event] = []
        failures: list[tuple[str, str]] = []
        idx = 0
        for payload in batch.payloads:
            try:
                records = self.parse(payload)
            except (ParseError, UnicodeDecodeError) as exc:
                failures.append((f"{base_ref}#{idx}", f"parse: {exc}"))
                idx += 1
                continue
            for rec in records:
                ref = f"{base_ref}#{idx}"
                idx += 1
                try:
                    ev = self.spec.map_record(rec, run_id=self.run_id, mode=self.mode, raw_ref=ref,
                                              ingest_batch_id=batch.batch_id, ingest_ts_utc=batch.received_ts_utc)
                    if ev is None:
                        continue
                    validate_event(ev)
                    events.append(ev)
                except (MappingError, ValidationError, ValueError) as exc:
                    failures.append((ref, f"{type(exc).__name__}: {exc}"))

        if batch.completeness is not None:
            problem = self._check_completeness(batch, events, failures)
            if problem:
                # K-17: quarantine the whole file. Emitting a partial file would create false breaks.
                self._to_dlq(base_ref, f"QUARANTINED file {batch.file_name}: {problem}", batch)
                self._health.quarantined_files += 1
                return 0

        for ref, reason in failures:
            self._to_dlq(ref, reason, batch)
        for ev in events:
            self._emit(ev)
            if isinstance(ev.payload, Execution):
                self._health.last_source_ts = ev.event_time
                lag = ev.ingest_ts_utc - ev.event_time
                self._health.max_ingest_lag_ns = max(self._health.max_ingest_lag_ns, lag)
        self._health.last_seen_ingest_ts = batch.received_ts_utc

        if batch.completeness is not None:
            cutoff = int(batch.completeness["cutoff_ts_utc"])
            self.bus.produce(CONTROL, self.cfg.source_id, json.dumps({
                "type": "FILE_CUTOFF", "source_id": self.cfg.source_id, "run_id": self.run_id,
                "cycle": batch.completeness.get("cycle"), "cutoff_ts_utc": cutoff, "raw_ref": base_ref,
                "record_count": batch.completeness.get("record_count"),
            }, sort_keys=True).encode())
            if self.cfg.cutoff_heartbeat:
                # File is complete up to its cutoff: that is a statement about source progress. A final
                # cycle may declare completeness through the pause window (no session trades 20:00-21:00).
                through = int(batch.completeness.get("complete_through_ts_utc") or cutoff)
                self.emit_heartbeat(max(cutoff, through), f"cutoff:{batch.completeness.get('cycle')}", base_ref)
        return len(events)

    def _check_completeness(self, batch: RawBatch, events: list[Event], failures: list[tuple[str, str]]) -> str | None:
        c = batch.completeness or {}
        execs = [e for e in events if isinstance(e.payload, Execution)]
        n_expected = c.get("record_count")
        if n_expected is not None and len(execs) + len(failures) != int(n_expected):
            return f"record_count {len(execs) + len(failures)} != marker {n_expected} (truncated?)"
        if c.get("total_qty") is not None and not failures:
            total = sum((e.payload.qty for e in execs), Decimal(0))  # type: ignore[union-attr]
            if total != Decimal(str(c["total_qty"])):
                return f"total_qty {total} != marker {c['total_qty']}"
        return None

    def _emit(self, ev: Event) -> None:
        # Key = source_id: one ordered stream per source so in-band HEARTBEATs never overtake data.
        self.bus.produce(STAGING_EXECUTION, ev.source_id, ev.to_bytes())
        if ev.entity_type is not EntityType.HEARTBEAT:
            self._health.events_emitted += 1

    def _to_dlq(self, raw_ref: str, reason: str, batch: RawBatch) -> None:
        self._health.dlq_count += 1
        self._health.errors.append(reason)
        self.bus.produce(dlq("adapter"), self.cfg.source_id, json.dumps({
            "source_id": self.cfg.source_id, "run_id": self.run_id, "raw_ref": raw_ref, "reason": reason,
            "batch_id": batch.batch_id,
        }, sort_keys=True).encode())
