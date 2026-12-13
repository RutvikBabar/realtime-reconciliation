from __future__ import annotations

from dataclasses import replace
from datetime import date
from pathlib import Path

from recon.config import MatchConfig, SourcesConfig
from recon.ids import deterministic_ulid
from recon.match.partition import PartitionMatcher
from recon.model import (
    Action,
    EntityType,
    Event,
    Execution,
    Mode,
    Session,
    SettlementCycle,
    Side,
    SourceType,
    WatermarkMarker,
)
from recon.numeric import d
from recon.timeutil import NS_PER_MIN, NS_PER_S

ROOT = Path(__file__).resolve().parents[1]
T0 = 1_797_000_000 * NS_PER_S  # 2026-12-12-ish, arbitrary event-time origin
TD = date(2026, 12, 16)


def cfgs() -> tuple[MatchConfig, SourcesConfig]:
    return MatchConfig.load(ROOT / "config/match_pairs.yaml"), SourcesConfig.load(ROOT / "config/sources.yaml")


def pm() -> PartitionMatcher:
    m, s = cfgs()
    return PartitionMatcher(0, m, s)


def ex(source: str, exec_id: str, *, t: int = 0, qty: str = "100", price: str = "10.00", side: Side = Side.BUY,
       action: Action = Action.NEW, version: int = 1, account: str = "ACC001", figi: str = "BBGSYN000001",
       alt: dict[str, str] | None = None, flags: tuple[str, ...] = (), session: Session = Session.CORE,
       mode: Mode = Mode.LIVE, src_ts: int | None = None) -> Event:
    x = Execution(
        exec_id=exec_id, side=side, qty=d(qty), price=d(price), exec_ts_utc=T0 + t, source_symbol="SYNA",
        source_account="X", alt_ids=dict(alt or {}), figi=figi, canonical_account_id=account,
        derived_trade_date=TD, derived_clearing_date=TD, derived_settle_date=date(2026, 12, 17),
        settlement_cycle=SettlementCycle.T1, session=session, date_flags=flags, venue="XNAS",
        fractional_qty_flag=d(qty) != d(qty).to_integral_value(),
    )
    st = {"oms_main": SourceType.INTERNAL, "broker_gs_fix": SourceType.BROKER,
          "clearing_csv": SourceType.CLEARING, "pb_json": SourceType.PRIME_BROKER}[source]
    return Event(event_id=deterministic_ulid((T0 + t) // 1_000_000, source, exec_id, str(version), action.value),
                 run_id="test", mode=mode, source_id=source, source_type=st, entity_type=EntityType.EXECUTION,
                 record_version=version, action=action, payload=x, source_ts_utc=None if src_ts is None else T0 + src_ts,
                 stage="enriched")


def wm(source: str, t: int) -> Event:
    return Event(event_id=deterministic_ulid(max(T0 + t, 0) // 1_000_000, source, "wm", str(t)), run_id="test",
                 mode=Mode.LIVE, source_id=source, source_type=SourceType.INTERNAL, entity_type=EntityType.WATERMARK,
                 record_version=1, action=Action.SNAPSHOT, payload=WatermarkMarker(source, T0 + t), stage="enriched")


def wm_all(t: int, sources=("oms_main", "broker_gs_fix", "clearing_csv", "pb_json")) -> list[Event]:
    return [wm(s, t) for s in sources]


def raised(p: PartitionMatcher) -> list[tuple[str, str]]:
    return [(b.break_type, b.scope) for b in p.breaks if b.kind == "RAISED"]


def open_types(p: PartitionMatcher) -> list[str]:
    st: dict[str, str] = {}
    for b in p.breaks:
        if b.kind == "RAISED":
            st[b.break_id] = b.break_type
        else:
            st.pop(b.break_id, None)
    return sorted(st.values())


MIN = NS_PER_MIN
SEC = NS_PER_S
__all__ = ["MIN", "SEC", "ex", "wm", "wm_all", "pm", "raised", "open_types", "replace"]
