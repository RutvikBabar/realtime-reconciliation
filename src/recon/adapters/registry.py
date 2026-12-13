"""Build adapters from sources.yaml. No source-specific code lives here."""

from __future__ import annotations

from pathlib import Path

from recon.adapters.base import Adapter
from recon.adapters.mapping import MappingSpec
from recon.adapters.transports import Clock, FileDropTransport, QueueTransport, Transport
from recon.archive import RawArchive
from recon.bus import Bus
from recon.config import SourceConfig, SourcesConfig
from recon.db import Database
from recon.model import Mode


def build_transport(cfg: SourceConfig, *, bus: Bus, db: Database, clock: Clock, base_dir: Path) -> Transport:
    t = cfg.transport
    kind = t["kind"]
    if kind == "queue":
        return QueueTransport(bus, t["topic"], clock)
    if kind == "file_drop":
        directory = Path(t["directory"])
        if not directory.is_absolute():
            directory = base_dir / directory
        return FileDropTransport(directory, t.get("pattern", "*"), db, cfg.source_id, clock,
                                 require_marker=bool(t.get("require_marker", True)))
    raise ValueError(f"{cfg.source_id}: transport {kind!r} is a Phase 8 extension (cdc, rest, sftp-native)")


def build_adapters(
    sources: SourcesConfig,
    mappings_dir: Path,
    *,
    bus: Bus,
    db: Database,
    archive: RawArchive,
    clock: Clock,
    run_id: str,
    mode_override: Mode | None = None,
    base_dir: Path,
    ingest_seq=None,  # noqa: ANN001
    transports: dict[str, Transport] | None = None,
) -> dict[str, Adapter]:
    out = {}
    for sid, cfg in sources.sources.items():
        spec = MappingSpec.load(mappings_dir / cfg.mapping)
        transport = (transports or {}).get(sid) or build_transport(cfg, bus=bus, db=db, clock=clock, base_dir=base_dir)
        out[sid] = Adapter(cfg, spec, transport, archive, bus, db, run_id=run_id, mode=mode_override, clock=clock,
                           ingest_seq=ingest_seq)
    return out
