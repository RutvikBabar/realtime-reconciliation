"""Enricher (plan §5.1): staging.execution -> enriched.execution (key = figi).

Responsibilities:
1. 23/5 trade/clearing/settle date derivation (recon.dates, pure).
2. Effective-dated symbology on *derived_trade_date* (never date(exec_ts_utc)).
3. Account resolution, venue MIC + session tagging, source-vs-derived date disagreement flags.
4. Watermarks: per-source watermark = max(event_time, heartbeat) - max_out_of_order, broadcast as an
   in-band WATERMARK marker into EVERY enriched partition. Each matcher partition is then a pure
   function of its own log -- the property that makes replay byte-identical regardless of how
   partitions are scheduled. (Plan v2.0 put heartbeats on a separate control topic; cross-topic
   interleaving is nondeterministic, so that design cannot give byte-identical replay.)
5. AMEND/CANCEL whose symbol resolves to a *different* figi than the original: a synthetic CANCEL is
   routed to the old figi's partition, so the original's partition never keeps an orphan leg.
6. Source SLA tracking -> SOURCE_LATE breaks (event-time, deterministic).
"""

from __future__ import annotations

import json
from functools import lru_cache
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from recon.analytics import AnalyticsSink
from recon.breaks.events import BreakEvent, break_id
from recon.bus import BREAKS, ENRICHED_EXECUTION, STAGING_EXECUTION, InMemoryBus, dlq
from recon.config import SourcesConfig
from recon.dates import TradingCalendar, derive_dates, settle_date
from recon.dates.calendar import CalendarExpiredError
from recon.enrich.refdata import RefData, UnmappedAccountError, UnmappedSymbolError
from recon.ids import deterministic_ulid
from recon.model import (
    Action,
    EntityType,
    Event,
    Execution,
    Mode,
    SettlementCycle,
    WatermarkMarker,
)
from recon.numeric import d_str
from recon.timeutil import NS_PER_MS, NS_PER_S, from_datetime

ET = ZoneInfo("America/New_York")


@dataclass
class _SourceState:
    max_event_ts: int | None = None
    last_broadcast_wm: int | None = None
    mode: str = "LIVE"
    late_raised: set[str] = field(default_factory=set)


@dataclass
class EnricherStats:
    consumed: int = 0
    enriched: int = 0
    dlq: int = 0
    watermarks: int = 0
    figi_moves: int = 0


class Enricher:
    def __init__(
        self,
        bus: InMemoryBus,
        refdata: RefData,
        cal: TradingCalendar,
        sources: SourcesConfig,
        analytics: AnalyticsSink,
        *,
        watermark_interval_ns: int = NS_PER_S,
    ) -> None:
        self.bus = bus
        self.refdata = refdata
        self.cal = cal
        self.sources = sources
        self.analytics = analytics
        self.wm_interval = watermark_interval_ns
        self._offsets: dict[int, int] = {}
        self._src: dict[str, _SourceState] = {}
        # (run_id, source_id, exec_id) -> (figi, record_version). Enricher state is allowed (adapters are stateless).
        self._figi_index: dict[tuple[str, str, str], tuple[str, int]] = {}
        self.stats = EnricherStats()
        self._sla_due: int | None = None  # next expected-by instant worth re-checking (event time)

    # ------------------------------------------------------------------------------------------
    def poll(self, max_records: int = 100_000) -> int:
        n = 0
        for p in range(self.bus.partitions(STAGING_EXECUTION)):
            off = self._offsets.get(p, 0)
            recs = self.bus.consume(STAGING_EXECUTION, p, off, max_records)
            for r in recs:
                self.process(Event.from_json(r.value))
                n += 1
            if recs:
                self._offsets[p] = recs[-1].offset + 1
        self.analytics.flush()
        return n

    def process(self, ev: Event) -> None:
        self.stats.consumed += 1
        st = self._src.setdefault(ev.source_id, _SourceState(mode=ev.mode.value))
        if ev.entity_type is EntityType.HEARTBEAT:
            self._advance(ev, st, ev.event_time, force=True)
            return
        if ev.entity_type is not EntityType.EXECUTION:
            return  # POSITION/CASH/STATUS take the snapshot path (Phase 5 / 8)
        self.analytics.insert("raw_index", {"run_id": ev.run_id, "source_id": ev.source_id,
                                            "exec_id": ev.execution.exec_id, "record_version": ev.record_version,
                                            "raw_ref": ev.raw_ref, "exec_ts_utc": ev.execution.exec_ts_utc})
        try:
            out = self._enrich(ev)
        except (UnmappedSymbolError, UnmappedAccountError, CalendarExpiredError) as exc:
            self.stats.dlq += 1
            self.bus.produce(dlq("enricher"), ev.source_id, json.dumps(
                {"reason": f"{type(exc).__name__}: {exc}", "event": json.loads(ev.to_json())}, sort_keys=True).encode())
            self._advance(ev, st, ev.event_time)
            return
        self._route(out)
        self._advance(ev, st, ev.event_time)

    # ------------------------------------------------------------------------------------------
    def _enrich(self, ev: Event) -> Event:
        x = ev.execution
        scfg = self.sources.sources.get(ev.source_id)
        venue = self.refdata.resolve_venue(x.venue_raw, scfg.default_venue if scfg else None)
        dd = derive_dates(x.exec_ts_utc, self.cal, venue=venue, is_correction=ev.is_correction)
        sec = self.refdata.resolve_symbol(x.source_symbol, x.source_symbol_type, dd.trade_date)
        acct = self.refdata.resolve_account(ev.source_id, x.source_account, dd.trade_date)
        cycle = SettlementCycle(scfg.settlement_cycle) if scfg else SettlementCycle.T1
        sd = settle_date(dd.trade_date, cycle, self.cal)
        if sd is None:
            sd = x.source_settle_date
        flags = list(dd.flags)
        if x.source_trade_date is not None and x.source_trade_date != dd.trade_date:
            flags.append("SOURCE_TD_DISAGREES")
        if x.source_settle_date is not None and sd is not None and x.source_settle_date != sd:
            flags.append("SOURCE_SD_DISAGREES")
        if x.source_clearing_date is not None and x.source_clearing_date != dd.clearing_date:
            flags.append("SOURCE_CD_DISAGREES")
        enriched = replace(
            x,
            figi=sec.figi, cusip=sec.cusip, isin=sec.isin, ticker=self.refdata.ticker_on(sec.figi, dd.trade_date),
            venue=venue, session=dd.session, canonical_account_id=acct,
            derived_trade_date=dd.trade_date, derived_clearing_date=dd.clearing_date,
            settlement_cycle=cycle, derived_settle_date=sd, date_rule_version=dd.rule_version,
            date_flags=tuple(flags),
        )
        return ev.with_payload(enriched, stage="enriched")

    def _route(self, ev: Event) -> None:
        x = ev.execution
        assert x.figi is not None
        key = (ev.run_id, ev.source_id, x.exec_id)
        prior = self._figi_index.get(key)
        if prior is not None and prior[0] != x.figi and ev.action is not Action.NEW and ev.record_version > prior[1]:
            # Symbol changed on amend: retract from the old partition so no orphan leg survives there.
            self.stats.figi_moves += 1
            cancel = replace(ev, action=Action.CANCEL,
                             event_id=deterministic_ulid(ev.event_time // NS_PER_MS, ev.event_id, "figi-move"),
                             payload=replace(x, figi=prior[0]))
            self._publish(cancel)
            # In the new partition the original is unknown: the matcher inserts an unknown AMEND as NEW.
        if prior is None or ev.record_version >= prior[1]:
            self._figi_index[key] = (x.figi, ev.record_version)
        self._publish(ev)

    def _publish(self, ev: Event) -> None:
        x = ev.execution
        self.bus.produce(ENRICHED_EXECUTION, x.figi or "", ev.to_bytes())
        self.stats.enriched += 1
        self.analytics.insert("canonical_execution", {
            "run_id": ev.run_id, "mode": ev.mode.value, "source_id": ev.source_id, "exec_id": x.exec_id,
            "record_version": ev.record_version, "action": ev.action.value, "event_id": ev.event_id,
            "figi": x.figi, "canonical_account_id": x.canonical_account_id, "side": x.side.value,
            "qty": d_str(x.qty), "price": d_str(x.price), "exec_ts_utc": x.exec_ts_utc,
            "derived_trade_date": x.derived_trade_date.isoformat() if x.derived_trade_date else None,
            "derived_settle_date": x.derived_settle_date.isoformat() if x.derived_settle_date else None,
            "session": x.session.value if x.session else None, "venue": x.venue, "date_flags": list(x.date_flags),
            "raw_ref": ev.raw_ref, "ingest_ts_utc": ev.ingest_ts_utc, "mapping_version": ev.mapping_version,
            "date_rule_version": x.date_rule_version, "alt_ids": dict(x.alt_ids),
        })

    # ---- watermarks + SLA --------------------------------------------------------------------
    def _advance(self, ev: Event, st: _SourceState, event_time: int, force: bool = False) -> None:
        if st.max_event_ts is None or event_time > st.max_event_ts:
            st.max_event_ts = event_time
        scfg = self.sources.sources.get(ev.source_id)
        ooo = scfg.max_out_of_order if scfg else 0
        wm = st.max_event_ts - ooo
        due = st.last_broadcast_wm is None or wm >= st.last_broadcast_wm + self.wm_interval
        if (force and (st.last_broadcast_wm is None or wm > st.last_broadcast_wm)) or due:
            st.last_broadcast_wm = wm
            marker = Event(
                event_id=deterministic_ulid(max(wm, 0) // NS_PER_MS, ev.source_id, "wm", str(wm)),
                run_id=ev.run_id, mode=ev.mode, source_id=ev.source_id, source_type=ev.source_type,
                entity_type=EntityType.WATERMARK, record_version=1, action=Action.SNAPSHOT,
                payload=WatermarkMarker(ev.source_id, wm), stage="enriched",
            )
            self.bus.broadcast(ENRICHED_EXECUTION, ev.source_id, marker.to_bytes())
            self.stats.watermarks += 1
            self._check_sla(ev.run_id, ev.mode, ev.source_id)

    def watermark(self, source_id: str) -> int | None:
        st = self._src.get(source_id)
        if st is None or st.max_event_ts is None:
            return None
        scfg = self.sources.sources.get(source_id)
        return st.max_event_ts - (scfg.max_out_of_order if scfg else 0)

    def broadcast_watermark(self, source_id: str) -> int | None:
        """The watermark downstream partitions have actually been told (what the matcher acts on)."""
        st = self._src.get(source_id)
        return None if st is None else st.last_broadcast_wm

    def _check_sla(self, run_id: str, mode: Mode, source_id: str) -> None:
        live = [s.max_event_ts for sid, s in self._src.items() if s.max_event_ts is not None
                and not (self.sources.sources.get(sid) and self.sources.sources[sid].sla)]
        if not live:
            return
        ref = max(live)
        moved = self.sources.sources.get(source_id)
        # Fast path: nothing can change unless an SLA source moved (possible resolution) or the
        # reference clock passed the next expected-by deadline (possible SOURCE_LATE).
        if not (moved and moved.sla) and self._sla_due is not None and ref <= self._sla_due:
            return
        self._sla_due = None
        try:
            td = derive_dates(ref, self.cal).trade_date
        except CalendarExpiredError:
            return
        for sid, scfg in self.sources.sources.items():
            if not scfg.sla:
                continue
            st = self._src.setdefault(sid, _SourceState(mode=scfg.mode))
            src_clock = st.max_event_ts if st.max_event_ts is not None else -1
            for w in scfg.sla:
                cutoff = _session_instant(td, w.cutoff_local)
                expected_by = _session_instant(td, w.expected_by_local)
                if expected_by >= ref and (self._sla_due is None or expected_by < self._sla_due):
                    self._sla_due = expected_by
                if ref <= expected_by and not st.late_raised:
                    continue  # nothing due, nothing raised
                label = f"{td.isoformat()}:{w.label}"
                bid = break_id(run_id, sid, "SOURCE_LATE", label)
                if label not in st.late_raised and ref > expected_by and src_clock < cutoff:
                    st.late_raised.add(label)
                    self._emit_break(BreakEvent("RAISED", bid, "SOURCE_LATE", sid, run_id, scfg.mode, ref,
                                                trade_date=td.isoformat(),
                                                details={"window": w.label, "cutoff_ts_utc": cutoff,
                                                         "expected_by_ts_utc": expected_by},
                                                rule_version=self.sources.version))
                elif label in st.late_raised and src_clock >= cutoff and f"{label}:resolved" not in st.late_raised:
                    st.late_raised.add(f"{label}:resolved")
                    self._emit_break(BreakEvent("RESOLVED", bid, "SOURCE_LATE", sid, run_id, scfg.mode,
                                                src_clock, trade_date=td.isoformat(), resolution="SOURCE_ARRIVED",
                                                rule_version=self.sources.version))
        if self._sla_due is None:
            # Every window of this trade date is past: re-check after the 21:00 rollover can bring new ones.
            self._sla_due = ref + 30 * 60 * NS_PER_S

    def _emit_break(self, be: BreakEvent) -> None:
        self.bus.produce(BREAKS, be.break_id, be.to_json().encode())


@lru_cache(maxsize=4096)
def _session_instant(trade_date: date, local_t) -> int:  # noqa: ANN001
    """Local time belonging to the 23/5 session of ``trade_date`` (>= 21:00 means the evening before)."""
    cal_date = trade_date - timedelta(days=1) if local_t.hour >= 21 else trade_date
    return from_datetime(datetime.combine(cal_date, local_t, tzinfo=ET))
