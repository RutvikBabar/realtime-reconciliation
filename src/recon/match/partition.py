"""One matcher partition: a pure, deterministic function of its enriched.execution partition log.

No wall clock anywhere. Every time-based transition (grace expiry, pending-mismatch expiry,
aggregate-group expiry, eviction after allowed lateness) fires only when the *pair watermark*
(min over the pair's source watermarks, delivered in-band as WATERMARK markers) passes a deadline.

State is plain dicts/heaps with insertion-ordered iteration, so ``snapshot()`` is canonical and two
runs over the same log produce byte-identical snapshots and outputs.
"""

from __future__ import annotations

import hashlib
import heapq
import json
from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, ROUND_HALF_UP, Decimal
from typing import Any

from recon.breaks.events import BreakEvent, Leg, break_id
from recon.config import MatchConfig, PairConfig, SourcesConfig
from recon.ids import short_id
from recon.model import Action, EntityType, Event, Execution, Session
from recon.numeric import d_div, d_round, d_str

_ROUNDING = {"ROUND_HALF_UP": ROUND_HALF_UP, "ROUND_HALF_EVEN": ROUND_HALF_EVEN}
ItemKey = tuple[str, str]  # (source_id, exec_id)


def field_value(x: Execution, path: str) -> Any:
    if path.startswith("alt_ids."):
        return x.alt_ids.get(path.removeprefix("alt_ids."))
    return getattr(x, path)


def _norm(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, Decimal):
        return d_str(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return str(getattr(v, "value", v))


@dataclass
class Item:
    key: ItemKey
    side: str            # "L" | "R"
    event: Event
    deadline: int
    match_id: str | None = None
    group: str | None = None
    open_breaks: list[str] = field(default_factory=list)
    broke_missing: bool = False

    @property
    def x(self) -> Execution:
        return self.event.execution


@dataclass
class MatchRec:
    match_id: str
    legs: list[ItemKey]
    pass_name: str
    diffs: list[str]
    deadline: int | None
    raised: list[str] = field(default_factory=list)


@dataclass
class Group:
    gkey: str
    members: list[ItemKey] = field(default_factory=list)
    deadline: int = 0
    matched: bool = False
    raised: list[str] = field(default_factory=list)
    match_id: str | None = None


@dataclass
class PairState:
    cfg: PairConfig
    items: dict[ItemKey, Item] = field(default_factory=dict)
    # pass name -> side -> key tuple -> ordered set of open, unmatched item keys
    index: dict[str, dict[str, dict[tuple[str, ...], dict[ItemKey, None]]]] = field(default_factory=dict)
    matches: dict[str, MatchRec] = field(default_factory=dict)
    groups: dict[str, Group] = field(default_factory=dict)
    heap: list[tuple[int, int, str, str]] = field(default_factory=list)


@dataclass
class ExecIndexEntry:
    version: int
    content: str
    action: str


class PartitionMatcher:
    def __init__(self, partition: int, match_cfg: MatchConfig, sources: SourcesConfig) -> None:
        self.partition = partition
        self.match_cfg = match_cfg
        self.sources = sources
        self.wm: dict[str, int] = {}
        self.execs: dict[ItemKey, ExecIndexEntry] = {}
        self.pairs: dict[str, PairState] = {p.pair_id: PairState(p) for p in match_cfg.pairs}
        self.source_breaks: dict[ItemKey, list[str]] = {}
        self._seq = 0
        self.offset = 0
        self.out: list[str] = []          # emitted break/match events, canonical JSON, in order
        self.breaks: list[BreakEvent] = []
        self.match_rows: list[dict[str, Any]] = []
        self.stats = {"stale": 0, "redelivered": 0, "duplicate": 0, "late_items": 0, "matched": 0,
                      "superseded": 0, "auto_matched_late": 0}
        self._run_id = ""
        self._mode = "LIVE"
        self.open_break_ids: dict[str, None] = {}

    # ================================================================== event entry point =====
    def apply(self, ev: Event) -> None:
        if ev.entity_type is EntityType.WATERMARK:
            self.apply_watermark(ev.run_id, ev.mode.value, ev.payload.source_id,  # type: ignore[union-attr]
                                 ev.payload.watermark_utc)  # type: ignore[union-attr]
            return
        self._run_id = ev.run_id
        self._mode = ev.mode.value
        if ev.entity_type is not EntityType.EXECUTION:
            return
        self._execution(ev)

    def apply_watermark(self, run_id: str, mode: str, sid: str, wm: int) -> None:
        """Hot path: watermark markers are ~85% of matcher input (broadcast to every partition)."""
        self._run_id = run_id
        self._mode = mode
        if wm > self.wm.get(sid, -(1 << 62)):
            self.wm[sid] = wm
            for ps in self.pairs.values():
                if sid in ps.cfg.sources and ps.heap and ps.heap[0][0] < wm:
                    self._expire(ps)

    # ================================================================== executions ============
    def _execution(self, ev: Event) -> None:
        x = ev.execution
        key: ItemKey = (ev.source_id, x.exec_id)
        content = hashlib.sha256(json.dumps(
            [ev.action.value, ev.record_version, json.loads(ev.to_json())["payload"]], sort_keys=True).encode()).hexdigest()
        prev = self.execs.get(key)
        if prev is not None:
            if ev.record_version < prev.version:
                self.stats["stale"] += 1
                return
            if ev.record_version == prev.version:
                if content == prev.content:
                    self.stats["redelivered"] += 1      # at-least-once redelivery / FIX PossDup resend
                    return
                self.stats["duplicate"] += 1
                bid = break_id(self._run_id, ev.source_id, "DUPLICATE", x.exec_id, str(ev.record_version))
                self._raise(BreakEvent("RAISED", bid, "DUPLICATE", ev.source_id, self._run_id, self._mode_for_source(ev),
                                       ev.event_time, **self._attrs(x), legs=(self._leg(ev),),
                                       details={"reason": "same exec_id and record_version, different content"}))
                return
        self.execs[key] = ExecIndexEntry(ev.record_version, content, ev.action.value)
        self._source_level_checks(ev)

        for ps in self.pairs.values():
            side = ps.cfg.side_of(ev.source_id)
            if side is None or not self._passes_filter(ps.cfg, side, x):
                continue
            existing = ps.items.get(key)
            if ev.action is Action.NEW or (ev.action is Action.AMEND and existing is None):
                if existing is not None:
                    self._remove_item(ps, existing, ev.event_time, reason="REPLACED")
                self._insert(ps, Item(key, side, ev, 0), ev.event_time)
            elif ev.action is Action.AMEND:
                assert existing is not None
                self._remove_item(ps, existing, ev.event_time, reason="AMEND", keep_breaks=True)
                new = Item(key, side, ev, 0, open_breaks=list(existing.open_breaks), broke_missing=existing.broke_missing)
                self._insert(ps, new, ev.event_time, refresh=True)
            elif ev.action in (Action.CANCEL, Action.BUST):
                if existing is not None:
                    self._remove_item(ps, existing, ev.event_time, reason=ev.action.value)
                    self._resolve_all(ps, existing.open_breaks, ev.event_time, "CANCELLED")

    def _source_level_checks(self, ev: Event) -> None:
        x = ev.execution
        key = (ev.source_id, x.exec_id)
        wanted: dict[str, dict[str, Any]] = {}
        if x.session is Session.PAUSE_ANOMALY or "NON_SESSION_TIME" in x.date_flags:
            wanted["SESSION_ANOMALY"] = {"session": x.session.value if x.session else None, "flags": list(x.date_flags)}
        if "SOURCE_TD_DISAGREES" in x.date_flags:
            wanted["TRADE_DATE_MISMATCH"] = {"source_trade_date": _norm(x.source_trade_date),
                                             "derived_trade_date": _norm(x.derived_trade_date)}
        if "SOURCE_SD_DISAGREES" in x.date_flags:
            wanted["SETTLE_DATE_MISMATCH"] = {"source_settle_date": _norm(x.source_settle_date),
                                              "derived_settle_date": _norm(x.derived_settle_date)}
        if ev.action in (Action.CANCEL, Action.BUST):
            wanted = {}
        current = self.source_breaks.setdefault(key, [])
        for bt, details in wanted.items():
            bid = break_id(self._run_id, ev.source_id, bt, x.exec_id)
            if bid not in current:
                current.append(bid)
                self._raise(BreakEvent("RAISED", bid, bt, ev.source_id, self._run_id, self._mode_for_source(ev),
                                       ev.event_time, **self._attrs(x), legs=(self._leg(ev),), details=details))
        for bid in list(current):
            bt = next((t for t in ("SESSION_ANOMALY", "TRADE_DATE_MISMATCH", "SETTLE_DATE_MISMATCH")
                       if break_id(self._run_id, ev.source_id, t, x.exec_id) == bid), None)
            if bt not in wanted:
                current.remove(bid)
                self._resolve(bid, bt or "UNKNOWN", ev.source_id, ev.event_time,
                              "CANCELLED" if ev.action in (Action.CANCEL, Action.BUST) else "CORRECTED_BY_SOURCE")

    # ================================================================== insert / match =======
    def _insert(self, ps: PairState, item: Item, now: int, refresh: bool = False) -> None:
        cfg = ps.cfg
        x = item.x
        if self.wm and x.exec_ts_utc < self._pair_wm(ps, default=-(1 << 62)):
            self.stats["late_items"] += 1
        # Re-hydrated / amended items get a refreshed event-time grace window anchored at `now`.
        item.deadline = (max(x.exec_ts_utc, now) if refresh else x.exec_ts_utc) + cfg.grace_period
        ps.items[item.key] = item

        if cfg.aggregation_eligibility and field_value(x, cfg.aggregation_eligibility) is not None \
                and any(p.kind == "aggregate" for p in cfg.passes):
            self._group_add(ps, item, now)
            return

        for p in cfg.passes:
            if p.kind == "aggregate":
                continue
            mine = p.left_key if item.side == "L" else p.right_key
            k = tuple(_norm(field_value(x, f)) for f in mine)
            if any(v == "" for v in k):
                continue
            other = "R" if item.side == "L" else "L"
            bucket = ps.index.setdefault(p.name, {}).setdefault(other, {}).get(k)
            cand = self._choose(ps, p.kind, item, bucket)
            if cand is not None:
                self._make_match(ps, p.name, item, ps.items[cand], now)
                return
        # unmatched: index under every pass it is eligible for, then wait for grace
        for p in cfg.passes:
            if p.kind == "aggregate":
                continue
            mine = p.left_key if item.side == "L" else p.right_key
            k = tuple(_norm(field_value(x, f)) for f in mine)
            if any(v == "" for v in k):
                continue
            ps.index.setdefault(p.name, {}).setdefault(item.side, {}).setdefault(k, {})[item.key] = None
        self._push(ps, item.deadline, "item", item.key)
        if self._pair_wm(ps) > item.deadline:
            self._expire(ps)

    def _choose(self, ps: PairState, kind: str, item: Item, bucket: dict[ItemKey, None] | None) -> ItemKey | None:
        if not bucket:
            return None
        if kind == "id":
            return next(iter(bucket))
        tol = ps.cfg.tolerances
        best: tuple[int, int, str, str] | None = None
        for ck in bucket:
            c = ps.items[ck].x
            dt = abs(c.exec_ts_utc - item.x.exec_ts_utc)
            if tol.time_window and dt > tol.time_window:
                continue
            if not tol.price_ok(item.x.price, c.price):
                continue
            cand = (dt, c.exec_ts_utc, ck[0], ck[1])
            if best is None or cand < best:
                best = cand
        return None if best is None else (best[2], best[3])

    def _unindex(self, ps: PairState, item: Item) -> None:
        for p in ps.cfg.passes:
            if p.kind == "aggregate":
                continue
            mine = p.left_key if item.side == "L" else p.right_key
            k = tuple(_norm(field_value(item.x, f)) for f in mine)
            bucket = ps.index.get(p.name, {}).get(item.side, {}).get(k)
            if bucket is not None:
                bucket.pop(item.key, None)
                if not bucket:
                    del ps.index[p.name][item.side][k]

    def _make_match(self, ps: PairState, pass_name: str, a: Item, b: Item, now: int) -> None:
        self._unindex(ps, a)
        self._unindex(ps, b)
        left, right = (a, b) if a.side == "L" else (b, a)
        diffs = self._compare(ps.cfg, left.x, right.x)
        mid = short_id("m", ps.cfg.pair_id, left.key[0], left.key[1], str(left.event.record_version),
                       right.key[0], right.key[1], str(right.event.record_version))
        deadline = max(left.x.exec_ts_utc, right.x.exec_ts_utc) + ps.cfg.grace_period if diffs else None
        m = MatchRec(mid, [left.key, right.key], pass_name, diffs, deadline)
        ps.matches[mid] = m
        left.match_id = right.match_id = mid
        self.stats["matched"] += 1
        self._match_row(ps, m, now, "MATCHED" if not diffs else "MATCHED_WITH_DIFFERENCES")
        # Any MISSING_* raised for either leg is now answered by a late arrival.
        for it in (left, right):
            for bid in list(it.open_breaks):
                if bid.startswith("brk_") and bid in self._missing_ids(ps, it):
                    it.open_breaks.remove(bid)
                    self._resolve(bid, "MISSING", ps.cfg.pair_id, now, "AUTO_MATCHED_LATE")
            it.broke_missing = False
        if not diffs:
            for it in (left, right):
                self._resolve_all(ps, it.open_breaks, now, "AUTO_MATCHED_LATE")
                it.open_breaks.clear()
        else:
            # Attribute differences also get a grace window so an in-flight AMEND can fix them.
            self._push(ps, deadline, "match", mid)  # type: ignore[arg-type]
            if self._pair_wm(ps) > deadline:  # type: ignore[operator]
                self._expire(ps)

    def _missing_ids(self, ps: PairState, it: Item) -> set[str]:
        return {break_id(self._run_id, ps.cfg.pair_id, t, *[f"{it.key[0]}|{it.key[1]}"])
                for t in ("MISSING_EXTERNAL", "MISSING_INTERNAL")}

    def _compare(self, cfg: PairConfig, l: Execution, r: Execution) -> list[str]:
        out = []
        tol = cfg.tolerances
        for f in cfg.compare_fields:
            if f == "side" and l.side != r.side:
                out.append("SIDE_MISMATCH")
            elif f == "qty" and not tol.qty_ok(l.qty, r.qty):
                out.append("QTY_MISMATCH")
            elif f == "price" and not tol.price_ok(l.price, r.price):
                out.append("PRICE_MISMATCH")
            elif f == "figi" and l.figi != r.figi:
                out.append("SYMBOL_MISMATCH")
            elif f == "derived_settle_date" and l.derived_settle_date != r.derived_settle_date:
                out.append("SETTLE_DATE_MISMATCH")
            elif f == "derived_trade_date" and l.derived_trade_date != r.derived_trade_date:
                out.append("TRADE_DATE_MISMATCH")
            elif f == "canonical_account_id" and l.canonical_account_id != r.canonical_account_id:
                out.append("ACCOUNT_MISMATCH")
        return out

    # ================================================================== aggregation ==========
    def _gkey(self, ps: PairState, x: Execution) -> str:
        return "|".join(_norm(field_value(x, f)) for f in ps.cfg.aggregation_group_key)

    def _group_add(self, ps: PairState, item: Item, now: int) -> None:
        gk = self._gkey(ps, item.x)
        g = ps.groups.setdefault(gk, Group(gk))
        item.group = gk
        g.members.append(item.key)
        self._group_eval(ps, g, now)

    def _group_totals(self, ps: PairState, g: Group) -> dict[str, tuple[Decimal, Decimal]]:
        tot = {"L": (Decimal(0), Decimal(0)), "R": (Decimal(0), Decimal(0))}
        for k in g.members:
            it = ps.items[k]
            q, n = tot[it.side]
            tot[it.side] = (q + it.x.qty, n + it.x.qty * it.x.price)
        return tot

    def _group_status(self, ps: PairState, g: Group) -> tuple[bool, str | None, dict[str, str]]:
        tol = ps.cfg.tolerances
        tot = self._group_totals(ps, g)
        (lq, ln), (rq, rn) = tot["L"], tot["R"]
        info = {"left_qty": d_str(lq), "right_qty": d_str(rq)}
        if lq == 0 or rq == 0 or not tol.qty_ok(lq, rq):
            return False, "AGGREGATE_QTY_MISMATCH", info
        lv, rv = d_div(ln, lq), d_div(rn, rq)
        if tol.vwap_round_places is not None:
            rnd = _ROUNDING[tol.vwap_rounding]
            lv, rv = d_round(lv, tol.vwap_round_places, rnd), d_round(rv, tol.vwap_round_places, rnd)
        info.update(left_vwap=d_str(lv), right_vwap=d_str(rv))
        if not tol.price_ok(lv, rv):
            return False, "PRICE_MISMATCH", info
        return True, None, info

    def _group_eval(self, ps: PairState, g: Group, now: int) -> None:
        ok, _, info = self._group_status(ps, g)
        latest = max(ps.items[k].x.exec_ts_utc for k in g.members)
        if ok:
            if not g.matched:
                g.matched = True
                mid = short_id("m", ps.cfg.pair_id, "agg", g.gkey, *[f"{a}|{b}" for a, b in g.members])
                g.match_id = mid
                m = MatchRec(mid, list(g.members), "aggregate", [], None)
                ps.matches[mid] = m
                for k in g.members:
                    ps.items[k].match_id = mid
                self.stats["matched"] += 1
                self._match_row(ps, m, now, "MATCHED", extra=info)
                resolution = "AUTO_MATCHED_LATE" if g.raised else "MATCHED"
                for bid in g.raised:
                    self._resolve(bid, "AGGREGATE", ps.cfg.pair_id, now, resolution)
                g.raised.clear()
            return
        if g.matched:
            g.matched = False
            m = ps.matches.get(g.match_id or "")
            if m is not None:
                self._supersede(ps, m, now, "GROUP_CHANGED")
            for k in g.members:
                ps.items[k].match_id = None
            g.match_id = None
        g.deadline = max(latest, now if g.raised else latest) + ps.cfg.grace_period
        self._push(ps, g.deadline, "group", g.gkey)
        if self._pair_wm(ps) > g.deadline:
            self._expire(ps)

    # ================================================================== removal / cascades ===
    def _remove_item(self, ps: PairState, item: Item, now: int, *, reason: str, keep_breaks: bool = False) -> None:
        """Remove ``item`` (amend/cancel). If matched: MATCH_SUPERSEDED + re-hydrate surviving legs."""
        ps.items.pop(item.key, None)
        self._unindex(ps, item)
        if item.group is not None:
            g = ps.groups.get(item.group)
            if g is not None and item.key in g.members:
                g.members.remove(item.key)
                if g.members:
                    self._group_eval(ps, g, now)
                elif not keep_breaks:
                    for bid in g.raised:
                        self._resolve(bid, "AGGREGATE", ps.cfg.pair_id, now, "CANCELLED")
                    del ps.groups[item.group]
            return
        if item.match_id is not None and item.match_id in ps.matches:
            m = ps.matches[item.match_id]
            self._supersede(ps, m, now, reason)
            for other_key in m.legs:
                if other_key == item.key:
                    continue
                other = ps.items.get(other_key)
                if other is None:
                    continue
                # Re-hydrate: back to the open pool with a refreshed event-time grace window.
                other.match_id = None
                other.open_breaks.extend(b for b in m.raised if b not in other.open_breaks)
                ps.items.pop(other_key, None)
                self._insert(ps, Item(other.key, other.side, other.event, 0, open_breaks=other.open_breaks,
                                      broke_missing=other.broke_missing), now, refresh=True)
            if not keep_breaks:
                for bid in m.raised:
                    if bid not in item.open_breaks:
                        item.open_breaks.append(bid)

    def _supersede(self, ps: PairState, m: MatchRec, now: int, reason: str) -> None:
        ps.matches.pop(m.match_id, None)
        self.stats["superseded"] += 1
        self._emit({"type": "MATCH_SUPERSEDED", "pair_id": ps.cfg.pair_id, "match_id": m.match_id,
                    "reason": reason, "event_ts": now})
        self.match_rows.append({"run_id": self._run_id, "pair_id": ps.cfg.pair_id, "match_id": m.match_id,
                                "status": "SUPERSEDED", "reason": reason, "event_ts": now,
                                "pass_used": m.pass_name, "legs": [list(k) for k in m.legs]})

    # ================================================================== watermark expiry =====
    def _pair_wm(self, ps: PairState, default: int = -(1 << 62)) -> int:
        vals = [self.wm.get(s) for s in ps.cfg.sources]
        if any(v is None for v in vals):
            return default
        return min(vals)  # type: ignore[type-var]

    def _push(self, ps: PairState, deadline: int, kind: str, key: Any) -> None:
        self._seq += 1
        heapq.heappush(ps.heap, (deadline, self._seq, kind, json.dumps(key)))

    def _expire(self, ps: PairState) -> None:
        wm = self._pair_wm(ps)
        cfg = ps.cfg
        while ps.heap and ps.heap[0][0] < wm:
            deadline, _, kind, raw = heapq.heappop(ps.heap)
            key = json.loads(raw)
            if kind == "item":
                it = ps.items.get(tuple(key))  # type: ignore[arg-type]
                if it is None or it.match_id is not None or it.deadline != deadline or it.group is not None:
                    continue
                if not it.broke_missing:
                    bt = "MISSING_EXTERNAL" if it.side == "L" else "MISSING_INTERNAL"
                    bid = break_id(self._run_id, cfg.pair_id, bt, f"{it.key[0]}|{it.key[1]}")
                    it.broke_missing = True
                    if bid not in it.open_breaks:
                        it.open_breaks.append(bid)
                    self._raise(BreakEvent("RAISED", bid, bt, cfg.pair_id, self._run_id, self._pair_mode(ps),
                                           deadline, **self._attrs(it.x), legs=(self._leg(it.event),),
                                           details={"grace_period_ns": cfg.grace_period, "pair_watermark": wm}))
                self._push(ps, it.x.exec_ts_utc + cfg.allowed_lateness, "evict", list(it.key))
            elif kind == "match":
                m = ps.matches.get(key)
                if m is None or m.deadline != deadline:
                    continue
                legs = [ps.items[k] for k in m.legs if k in ps.items]
                for bt in m.diffs:
                    bid = break_id(self._run_id, cfg.pair_id, bt, *[f"{k[0]}|{k[1]}" for k in m.legs])
                    if bid in m.raised:
                        continue
                    m.raised.append(bid)
                    for it in legs:
                        if bid not in it.open_breaks:
                            it.open_breaks.append(bid)
                    l, r = legs[0].x, legs[-1].x
                    self._raise(BreakEvent("RAISED", bid, bt, cfg.pair_id, self._run_id, self._pair_mode(ps), deadline,
                                           **self._attrs(l), legs=tuple(self._leg(i.event) for i in legs),
                                           details={"left": _cmp_view(l), "right": _cmp_view(r), "pass_used": m.pass_name}))
                self._push(ps, max(i.x.exec_ts_utc for i in legs) + cfg.allowed_lateness, "evict_match", m.match_id)
            elif kind == "group":
                g = ps.groups.get(key)
                if g is None or g.matched or g.deadline != deadline:
                    continue
                ok, bt, info = self._group_status(ps, g)
                if ok or bt is None:
                    continue
                bid = break_id(self._run_id, cfg.pair_id, bt, "group", g.gkey)
                if bid not in g.raised:
                    g.raised.append(bid)
                    first = ps.items[g.members[0]].x
                    tot = self._group_totals(ps, g)
                    self._raise(BreakEvent("RAISED", bid, bt, cfg.pair_id, self._run_id, self._pair_mode(ps), deadline,
                                           figi=first.figi, canonical_account_id=first.canonical_account_id,
                                           trade_date=_norm(first.derived_trade_date),
                                           qty=d_str(tot["L"][0] - tot["R"][0]),
                                           notional=d_str(abs(tot["L"][1] - tot["R"][1])),
                                           legs=tuple(self._leg(ps.items[k].event) for k in g.members),
                                           details={"group_key": g.gkey, **info}))
                self._push(ps, deadline + cfg.allowed_lateness, "evict_group", g.gkey)
            elif kind == "evict":
                it = ps.items.get(tuple(key))  # type: ignore[arg-type]
                if it is not None and it.match_id is None and it.group is None:
                    self._unindex(ps, it)
                    del ps.items[it.key]
                    self.execs.pop(it.key, None)
            elif kind == "evict_match":
                m = ps.matches.pop(key, None)
                if m is not None:
                    for k in m.legs:
                        ps.items.pop(k, None)
            elif kind == "evict_group":
                g = ps.groups.pop(key, None)
                if g is not None:
                    for k in g.members:
                        ps.items.pop(k, None)

    # ================================================================== outputs ==============
    def _raise(self, be: BreakEvent) -> None:
        if be.break_id in self.open_break_ids:
            return
        self.open_break_ids[be.break_id] = None
        self.breaks.append(be)
        self._emit(json.loads(be.to_json()))

    def _resolve(self, bid: str, bt: str, scope: str, now: int, resolution: str) -> None:
        if bid not in self.open_break_ids:
            return
        del self.open_break_ids[bid]
        if resolution == "AUTO_MATCHED_LATE":
            self.stats["auto_matched_late"] += 1
        be = BreakEvent("RESOLVED", bid, bt, scope, self._run_id, self._mode, now, resolution=resolution)
        self.breaks.append(be)
        self._emit(json.loads(be.to_json()))

    def _resolve_all(self, ps: PairState, bids: list[str], now: int, resolution: str) -> None:
        for bid in list(bids):
            self._resolve(bid, "ANY", ps.cfg.pair_id, now, resolution)
        bids.clear()

    def _emit(self, obj: dict[str, Any]) -> None:
        self.out.append(json.dumps(obj, sort_keys=True, separators=(",", ":")))

    def _match_row(self, ps: PairState, m: MatchRec, now: int, status: str, extra: dict[str, str] | None = None) -> None:
        row = {"run_id": self._run_id, "pair_id": ps.cfg.pair_id, "match_id": m.match_id, "status": status,
               "pass_used": m.pass_name, "diffs": list(m.diffs), "event_ts": now,
               "legs": [list(k) for k in m.legs], "rule_version": self.match_cfg.version, **(extra or {})}
        self.match_rows.append(row)
        self._emit({"type": "MATCH", **row})

    def _attrs(self, x: Execution) -> dict[str, Any]:
        return {"figi": x.figi, "canonical_account_id": x.canonical_account_id,
                "trade_date": _norm(x.derived_trade_date), "qty": d_str(x.qty), "notional": d_str(x.qty * x.price)}

    def _leg(self, ev: Event) -> Leg:
        return Leg(ev.source_id, ev.execution.exec_id, ev.record_version, ev.event_id)

    def _passes_filter(self, cfg: PairConfig, side: str, x: Execution) -> bool:
        flt = cfg.left_filter if side == "L" else cfg.right_filter
        return all(_norm(field_value(x, f)) in allowed for f, allowed in flt.items())

    def _mode_for_source(self, ev: Event) -> str:
        if ev.mode.value == "REPLAY":
            return "REPLAY"
        s = self.sources.sources.get(ev.source_id)
        return s.mode if s else ev.mode.value

    def _pair_mode(self, ps: PairState) -> str:
        if self._mode == "REPLAY":
            return "REPLAY"
        modes = {self.sources.sources[s].mode for s in ps.cfg.sources if s in self.sources.sources}
        return "SHADOW" if "SHADOW" in modes else "LIVE"

    # ================================================================== snapshot =============
    def open_item_count(self) -> int:
        return sum(1 for ps in self.pairs.values() for it in ps.items.values() if it.match_id is None)

    def snapshot(self) -> bytes:
        """Canonical, byte-stable state image (RocksDB/MinIO checkpoint payload)."""
        def item(it: Item) -> dict[str, Any]:
            return {"key": list(it.key), "side": it.side, "event": json.loads(it.event.to_json()),
                    "deadline": it.deadline, "match_id": it.match_id, "group": it.group,
                    "open_breaks": it.open_breaks, "broke_missing": it.broke_missing}

        state = {
            "partition": self.partition, "offset": self.offset, "seq": self._seq, "run_id": self._run_id,
            "mode": self._mode, "wm": self.wm,
            "execs": [[list(k), v.version, v.content, v.action] for k, v in self.execs.items()],
            "source_breaks": [[list(k), v] for k, v in self.source_breaks.items()],
            "pairs": {pid: {
                "items": [item(it) for it in ps.items.values()],
                "matches": [[m.match_id, [list(k) for k in m.legs], m.pass_name, m.diffs, m.deadline, m.raised]
                            for m in ps.matches.values()],
                "groups": [[g.gkey, [list(k) for k in g.members], g.deadline, g.matched, g.raised, g.match_id]
                           for g in ps.groups.values()],
                "heap": sorted(ps.heap),
            } for pid, ps in self.pairs.items()},
            "stats": self.stats, "open_break_ids": list(self.open_break_ids),
        }
        return json.dumps(state, sort_keys=True, separators=(",", ":")).encode()

    @classmethod
    def restore(cls, data: bytes, match_cfg: MatchConfig, sources: SourcesConfig) -> PartitionMatcher:
        s = json.loads(data)
        pm = cls(s["partition"], match_cfg, sources)
        pm.offset, pm._seq, pm._run_id, pm._mode = s["offset"], s["seq"], s["run_id"], s["mode"]
        pm.wm = {k: int(v) for k, v in s["wm"].items()}
        pm.execs = {(k[0], k[1]): ExecIndexEntry(v, c, a) for k, v, c, a in s["execs"]}
        pm.source_breaks = {(k[0], k[1]): list(v) for k, v in s["source_breaks"]}
        pm.stats = dict(s["stats"])
        pm.open_break_ids = dict.fromkeys(s["open_break_ids"])
        for pid, p in s["pairs"].items():
            ps = pm.pairs[pid]
            for it in p["items"]:
                k = (it["key"][0], it["key"][1])
                ps.items[k] = Item(k, it["side"], Event.from_json(json.dumps(it["event"])), it["deadline"],
                                   it["match_id"], it["group"], list(it["open_breaks"]), it["broke_missing"])
            for mid, legs, pn, diffs, dl, raised in p["matches"]:
                ps.matches[mid] = MatchRec(mid, [(a, b) for a, b in legs], pn, diffs, dl, raised)
            for gk, members, dl, matched, raised, gmid in p["groups"]:
                ps.groups[gk] = Group(gk, [(a, b) for a, b in members], dl, matched, raised, gmid)
            ps.heap = [tuple(h) for h in p["heap"]]  # type: ignore[misc]
            heapq.heapify(ps.heap)
            for it in ps.items.values():
                if it.match_id is None and it.group is None:
                    for ps_pass in ps.cfg.passes:
                        if ps_pass.kind == "aggregate":
                            continue
                        mine = ps_pass.left_key if it.side == "L" else ps_pass.right_key
                        kk = tuple(_norm(field_value(it.x, f)) for f in mine)
                        if all(v != "" for v in kk):
                            ps.index.setdefault(ps_pass.name, {}).setdefault(it.side, {}).setdefault(kk, {})[it.key] = None
        return pm


def _cmp_view(x: Execution) -> dict[str, str]:
    return {"side": x.side.value, "qty": d_str(x.qty), "price": d_str(x.price), "figi": x.figi or "",
            "settle": _norm(x.derived_settle_date), "trade_date": _norm(x.derived_trade_date)}
