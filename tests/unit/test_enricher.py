"""Enricher: symbology on derived trade date, DLQ routing, date disagreement, in-band watermarks."""

from __future__ import annotations

import json
from datetime import date

from recon.analytics import MemoryAnalytics
from recon.bus import ENRICHED_EXECUTION, STAGING_EXECUTION, InMemoryBus
from recon.config import SourcesConfig
from recon.dates import load_calendar
from recon.enrich.enricher import Enricher
from recon.enrich.refdata import RefData
from recon.ids import deterministic_ulid
from recon.model import Action, EntityType, Event, Execution, Heartbeat, Mode, Side, SourceType
from recon.numeric import d
from tests.conftest import et_ns
from tests.helpers import ROOT


def _enricher(parts: int = 4):
    bus = InMemoryBus({STAGING_EXECUTION: 1, ENRICHED_EXECUTION: parts})
    rd = RefData.from_yaml(ROOT / "config/refdata/symbology.yaml", ROOT / "config/refdata/accounts.yaml")
    e = Enricher(bus, rd, load_calendar(ROOT / "config/calendar/us_equities.yaml"),
                 SourcesConfig.load(ROOT / "config/sources.yaml"), MemoryAnalytics())
    return bus, e


def _ev(symbol="SYNQ", ts=None, account="GS-7001", source="broker_gs_fix", std=None, version=1,
        action=Action.NEW, sym_type="TICKER", exec_id="V1"):
    ts = ts if ts is not None else et_ns(2026, 12, 15, 21, 5)
    x = Execution(exec_id=exec_id, side=Side.BUY, qty=d(100), price=d("21.40"), exec_ts_utc=ts, source_symbol=symbol,
                  source_symbol_type=sym_type, source_account=account, source_trade_date=std, venue_raw="24EX")
    return Event(deterministic_ulid(ts // 1_000_000, symbol, str(version)), "r", Mode.LIVE, source, SourceType.BROKER,
                 EntityType.EXECUTION, version, action, x, source_ts_utc=ts)


def _enriched(bus):
    return [Event.from_json(r.value) for r in bus.iter_all(ENRICHED_EXECUTION)]


def test_night_rename_resolves_on_derived_trade_date():
    bus, e = _enricher()
    e.process(_ev("SYNQ"))                    # Tue 21:05 ET: Wednesday trade date, new ticker valid
    out = [x for x in _enriched(bus) if x.entity_type is EntityType.EXECUTION]
    assert out[0].execution.figi == "BBGSYN000011"
    assert out[0].execution.derived_trade_date == date(2026, 12, 16)
    assert out[0].execution.canonical_account_id == "ACC001"
    assert out[0].execution.venue == "24EX"


def test_old_ticker_after_rename_goes_to_dlq_not_guessed():
    bus, e = _enricher()
    e.process(_ev("SYNR"))                    # old ticker is not valid for trade date 2026-12-16
    assert e.stats.dlq == 1
    assert "UnmappedSymbolError" in json.loads(next(bus.iter_all("dlq.enricher")).value)["reason"]
    e.process(_ev("SYNR", ts=et_ns(2026, 12, 15, 15, 0), exec_id="V2"))  # still valid on Tue core session
    assert e.stats.enriched == 1


def test_unmapped_account_to_dlq():
    _, e = _enricher()
    e.process(_ev(account="NOPE"))
    assert e.stats.dlq == 1


def test_source_trade_date_disagreement_is_flagged_never_overwritten():
    bus, e = _enricher()
    e.process(_ev(std=date(2026, 12, 15)))
    x = next(x for x in _enriched(bus) if x.entity_type is EntityType.EXECUTION).execution
    assert x.source_trade_date == date(2026, 12, 15)
    assert x.derived_trade_date == date(2026, 12, 16)
    assert "SOURCE_TD_DISAGREES" in x.date_flags


def test_watermark_markers_are_broadcast_in_band_to_every_partition():
    bus, e = _enricher(parts=4)
    hb = Event(deterministic_ulid(1, "hb"), "r", Mode.LIVE, "broker_gs_fix", SourceType.BROKER, EntityType.HEARTBEAT, 1,
               Action.SNAPSHOT, Heartbeat(et_ns(2026, 12, 16, 10, 0)))
    e.process(hb)
    for p in range(4):
        recs = bus.consume(ENRICHED_EXECUTION, p, 0)
        wms = [Event.from_json(r.value) for r in recs]
        assert wms and wms[-1].entity_type is EntityType.WATERMARK
        assert wms[-1].payload.watermark_utc == et_ns(2026, 12, 16, 10, 0) - 5_000_000_000  # minus max_out_of_order


def test_symbol_change_on_amend_retracts_from_old_partition():
    bus, e = _enricher(parts=8)
    e.process(_ev("SYNA", ts=et_ns(2026, 12, 16, 10, 0)))
    e.process(_ev("SYNB", ts=et_ns(2026, 12, 16, 10, 0), version=2, action=Action.AMEND))
    out = [x for x in _enriched(bus) if x.entity_type is EntityType.EXECUTION]
    assert [(x.action, x.execution.figi) for x in out] == [
        (Action.NEW, "BBGSYN000001"), (Action.CANCEL, "BBGSYN000001"), (Action.AMEND, "BBGSYN000002")]
    assert e.stats.figi_moves == 1


def test_cusip_and_isin_identifiers():
    rd = RefData.from_yaml(ROOT / "config/refdata/symbology.yaml", ROOT / "config/refdata/accounts.yaml")
    assert rd.resolve_symbol("99SYN0010", "CUSIP", date(2026, 12, 16)).figi == "BBGSYN000001"
    assert rd.resolve_symbol("US99SYN00443", "ISIN", date(2026, 12, 16)).figi == "BBGSYN000004"
    assert rd.ticker_on("BBGSYN000011", date(2026, 12, 15)) == "SYNR"
    assert rd.ticker_on("BBGSYN000011", date(2026, 12, 16)) == "SYNQ"
