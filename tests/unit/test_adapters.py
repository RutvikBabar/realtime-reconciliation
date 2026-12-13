"""Adapter framework: restart without gaps/duplicates, quarantine, file dedupe, YAML-only onboarding."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from recon.adapters.base import Adapter
from recon.adapters.mapping import MappingSpec
from recon.adapters.transports import FileDropTransport, QueueTransport
from recon.archive import ArchiveIntegrityError, LocalArchive
from recon.bus import STAGING_EXECUTION, InMemoryBus
from recon.config import SourcesConfig
from recon.db import Database
from recon.model import EntityType, Event
from tests.helpers import ROOT


def _oms_msg(i: int) -> bytes:
    return json.dumps({"type": "exec", "oms_exec_id": f"OX{i}", "account": "OMS-001", "symbol": "SYNA", "side": "B",
                       "qty": "100", "price": "42.00", "exec_time": f"2026-12-16T15:00:{i % 60:02d}Z"}).encode()


def _adapter(bus, db, archive, source="oms_main", transport=None):
    cfg = SourcesConfig.load(ROOT / "config/sources.yaml").sources[source]
    spec = MappingSpec.load(ROOT / "mappings" / cfg.mapping)
    transport = transport or QueueTransport(bus, cfg.transport["topic"], lambda: 0)
    return Adapter(cfg, spec, transport, archive, bus, db, run_id="r1", clock=lambda: 1_797_000_000_000_000_000)


def _staged(bus) -> list[Event]:
    return [Event.from_json(r.value) for r in bus.iter_all(STAGING_EXECUTION)]


def test_kill_restart_has_no_gaps_and_no_new_duplicates(tmp_path):
    bus, db = InMemoryBus(), Database(f"sqlite://{tmp_path / 'db.sqlite'}")
    archive = LocalArchive(tmp_path / "arch")
    for i in range(5):
        bus.produce("src.oms_main", "k", _oms_msg(i))
    a = _adapter(bus, db, archive)
    assert a.poll() == 5
    # "kill": new adapter instance + new DB connection, same durable checkpoint
    for i in range(5, 8):
        bus.produce("src.oms_main", "k", _oms_msg(i))
    db2 = Database(f"sqlite://{tmp_path / 'db.sqlite'}")
    b = _adapter(bus, db2, archive)
    assert b.poll() == 3
    ids = [e.execution.exec_id for e in _staged(bus)]
    assert ids == [f"OX{i}" for i in range(8)]


def test_crash_before_checkpoint_redelivers_identical_events(tmp_path):
    """At-least-once: a crash between emit and checkpoint re-emits byte-identical events (same event_id)."""
    bus, db, archive = InMemoryBus(), Database(), LocalArchive(tmp_path / "arch")
    bus.produce("src.oms_main", "k", _oms_msg(1))
    a = _adapter(bus, db, archive)
    a.checkpoint = lambda batch: None  # simulate crash before checkpoint
    a.poll()
    b = _adapter(bus, db, archive)
    b.poll()
    evs = _staged(bus)
    assert len(evs) == 2 and evs[0].to_json() == evs[1].to_json()  # downstream dedupes on idempotency key


def _drop(dirpath: Path, name: str, body: str, marker: dict | None):
    dirpath.mkdir(parents=True, exist_ok=True)
    (dirpath / name).write_text(body, encoding="utf-8")
    if marker is not None:
        (dirpath / f"{name}.done").write_text(json.dumps(marker), encoding="utf-8")


CSV = ("control_num,exec_id,cusip,side,qty,price,trade_date,settle_date,clearing_member,account,exec_time_utc,status,record_version\n"
       "C1,V1,99SYN0010,B,100,42.00,2026-12-16,2026-12-17,0161,CLR-001,2026-12-16T15:00:00Z,ACCEPTED,1\n"
       "C2,V2,99SYN0010,S,50,42.10,2026-12-16,2026-12-17,0161,CLR-001,2026-12-16T15:01:00Z,ACCEPTED,1\n")


def _clearing(tmp_path, bus, db):
    t = FileDropTransport(tmp_path / "drop", "*.csv", db, "clearing_csv", lambda: 0)
    return _adapter(bus, db, LocalArchive(tmp_path / "arch"), "clearing_csv", t)


def test_file_waits_for_completeness_marker_and_emits_cutoff_heartbeat(tmp_path):
    bus, db = InMemoryBus(), Database()
    a = _clearing(tmp_path, bus, db)
    _drop(tmp_path / "drop", "c00.csv", CSV, None)
    assert a.poll() == 0
    (tmp_path / "drop" / "c00.csv.done").write_text(json.dumps(
        {"record_count": 2, "total_qty": "150", "cutoff_ts_utc": 1_797_500_000_000_000_000, "cycle": "c00"}))
    assert a.poll() == 2
    kinds = [e.entity_type for e in _staged(bus)]
    assert kinds == [EntityType.EXECUTION, EntityType.EXECUTION, EntityType.HEARTBEAT]


def test_truncated_file_is_quarantined_whole(tmp_path):
    bus, db = InMemoryBus(), Database()
    a = _clearing(tmp_path, bus, db)
    _drop(tmp_path / "drop", "c01.csv", CSV, {"record_count": 3, "total_qty": "250", "cutoff_ts_utc": 1, "cycle": "c01"})
    assert a.poll() == 0
    assert a.health().quarantined_files == 1
    assert _staged(bus) == []
    dlq = [json.loads(r.value) for r in bus.iter_all("dlq.adapter")]
    assert "QUARANTINED" in dlq[0]["reason"]


def test_redropped_identical_file_is_ignored(tmp_path):
    bus, db = InMemoryBus(), Database()
    a = _clearing(tmp_path, bus, db)
    m = {"record_count": 2, "total_qty": "150", "cutoff_ts_utc": 1_797_500_000_000_000_000, "cycle": "c00"}
    _drop(tmp_path / "drop", "c00.csv", CSV, m)
    a.poll()
    _drop(tmp_path / "drop", "c00_resend.csv", CSV, m)   # same bytes, different name
    assert a.poll() == 0


def test_archive_is_immutable(tmp_path):
    arch = LocalArchive(tmp_path)
    o1 = arch.put("s", "b1", b"abc", 1_797_000_000_000_000_000, {})
    assert arch.put("s", "b1", b"abc", 1_797_000_000_000_000_000, {}).already_existed
    with pytest.raises(ArchiveIntegrityError):
        arch.put("s", "b1", b"abd", 1_797_000_000_000_000_000, {})
    assert arch.get(o1.raw_ref) == b"abc"


def test_fourth_source_needs_no_source_specific_code():
    """pb_json is onboarded with mappings/pb_json.yaml + a sources.yaml entry only."""
    src = ROOT / "src" / "recon"
    offenders = [p for p in src.rglob("*.py") if "synth" not in p.parts and "pb_json" in p.read_text(encoding="utf-8")]
    assert offenders == []
    offenders = [p for p in (src / "adapters").rglob("*.py")
                 if any(s in p.read_text(encoding="utf-8") for s in ("oms_main", "broker_gs_fix", "clearing_csv"))]
    assert offenders == []
