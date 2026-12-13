"""Deterministic synthetic trading day.

``generate(cfg)`` builds a coherent 23-hour ground-truth execution ledger for one trade date, then
derives four *raw* source views (bytes exactly as the source would send them):

  oms_main       JSON lines on a queue topic        (internal books; fractional + allocations)
  broker_gs_fix  FIX 4.4 drop copy on a queue topic (broker executions, omnibus block fills)
  clearing_csv   intraday CSV cycle files + .done   (clearing view, cut at cycle cutoffs)
  pb_json        nested JSON confirms on a queue    (prime broker, accounts ACC004/ACC005 only)

Every injected fault is labeled, so a run can compute exact precision / recall / false-break rate.
Same seed -> byte-identical output.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

from recon.adapters.parsers import build_fix_message
from recon.dates import TradingCalendar, derive_dates
from recon.numeric import d, d_div, d_round, d_str
from recon.timeutil import NS_PER_MIN, NS_PER_MS, NS_PER_S, fmt_iso, from_datetime, to_datetime

ET = ZoneInfo("America/New_York")
UTC_FIX_FMT = "%Y%m%d-%H:%M:%S"


@dataclass
class GenConfig:
    seed: int = 7
    trade_date: date = date(2026, 12, 16)
    n_execs: int = 1500
    n_avgpx_blocks: int = 20
    n_fractional_blocks: int = 15
    oms_broker_grace_ns: int = 2 * NS_PER_MIN
    clearing_grace_ns: int = 15 * NS_PER_MIN
    heartbeat_every_ns: int = 30 * NS_PER_S
    # Fault rates (per simple execution; mutually exclusive draw)
    faults: dict[str, float] = field(default_factory=lambda: {
        "drop_broker": 0.010, "drop_oms": 0.008, "drop_clearing": 0.010, "qty_broker": 0.008,
        "px_broker": 0.008, "side_broker": 0.004, "late_broker": 0.010, "amend_broker": 0.010,
        "late_amend_broker": 0.006, "cancel_both": 0.006, "cancel_broker_only": 0.006,
        "fix_resend": 0.010, "dup_clearing_conflict": 0.005, "drop_pb": 0.02,
    })
    night_td_error_rate: float = 0.05     # broker tag 75 = local calendar date on 21:00-23:59 trades
    clearing_spill_rate: float = 0.5      # near-cutoff execs that land in the next clearing cycle
    avgpx_short_rate: float = 0.15
    n_pause_prints: int = 2
    clearing_cycles_local: tuple[str, ...] = ("00:00", "03:00", "06:00", "09:00", "12:00", "15:00", "18:00", "20:00")
    clearing_delivery_delay_ns: int = 10 * NS_PER_MIN


@dataclass
class TruthExec:
    truth_id: str
    exec_ts: int
    figi: str
    ticker: str
    cusip: str
    isin: str
    account: str  # canonical
    side: str
    qty: Decimal
    price: Decimal
    order_id: str
    venue: str
    kind: str = "simple"  # simple | avgpx_fill | street_block | pause
    block_id: str | None = None
    fault: str | None = None


@dataclass(frozen=True)
class Expected:
    scope: str        # pair_id or source_id
    break_type: str
    key: str          # truth_id or block_id
    final: str = "OPEN"  # OPEN | AUTO_RESOLVED


@dataclass(order=True)
class Delivery:
    arrival_ts: int
    seq: int
    source_id: str = field(compare=False)
    kind: str = field(compare=False)            # queue | file
    topic: str | None = field(compare=False, default=None)
    payload: bytes = field(compare=False, default=b"")
    file_name: str | None = field(compare=False, default=None)
    marker: dict | None = field(compare=False, default=None)


@dataclass
class SyntheticDay:
    cfg: GenConfig
    truth: list[TruthExec]
    deliveries: list[Delivery]
    expected: list[Expected]
    id_map: dict[tuple[str, str], str]
    block_map: dict[tuple[str, str], str]
    late_truth_ids: set[str]
    session_start: int
    session_end: int
    clearing_cutoffs: list[int]

    def write(self, out_dir: str | Path) -> None:
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        with open(out / "truth.jsonl", "w", encoding="utf-8", newline="\n") as fh:
            for t in self.truth:
                fh.write(json.dumps({**t.__dict__, "qty": d_str(t.qty), "price": d_str(t.price)}, sort_keys=True) + "\n")
        with open(out / "expected_breaks.json", "w", encoding="utf-8", newline="\n") as fh:
            json.dump([e.__dict__ for e in sorted(self.expected, key=lambda e: (e.scope, e.break_type, e.key))],
                      fh, indent=1, sort_keys=True)
        with open(out / "deliveries.jsonl", "w", encoding="utf-8", newline="\n") as fh:
            for dl in self.deliveries:
                fh.write(json.dumps({"arrival_ts": dl.arrival_ts, "seq": dl.seq, "source_id": dl.source_id,
                                     "kind": dl.kind, "topic": dl.topic, "file_name": dl.file_name,
                                     "marker": dl.marker, "payload": dl.payload.decode("latin-1")},
                                    sort_keys=True) + "\n")


# ---------------------------------------------------------------------------------------------

def _load_universe(root: Path) -> tuple[list[dict], dict[str, dict[str, str]]]:
    sym = yaml.safe_load((root / "config/refdata/symbology.yaml").read_text(encoding="utf-8"))
    acc = yaml.safe_load((root / "config/refdata/accounts.yaml").read_text(encoding="utf-8"))
    # canonical -> source account code
    rev: dict[str, dict[str, str]] = {}
    for sid, m in acc["xref"].items():
        rev[sid] = {canon: code for code, canon in m.items()}
    return sym["securities"], rev


def _px(rng: random.Random, base: Decimal) -> Decimal:
    cents = int(base * 100) + rng.randint(-150, 150)
    cents = max(cents, 1)
    return d(f"{cents // 100}.{cents % 100:02d}")


def _local(tdate: date, hhmm: str, cal: TradingCalendar) -> int:
    hh, mm = (int(x) for x in hhmm.split(":"))
    return from_datetime(datetime.combine(tdate, time(hh, mm), tzinfo=ET))


def generate(cfg: GenConfig, cal: TradingCalendar, root: Path) -> SyntheticDay:
    rng = random.Random(cfg.seed)
    secs, acct_codes = _load_universe(root)
    td = cfg.trade_date
    if not cal.is_trading_day(td):
        raise ValueError(f"{td} is not a trading day")
    prev = td - timedelta(days=1)
    s_start = from_datetime(datetime.combine(prev, time(21, 0), tzinfo=ET))
    s_end = from_datetime(datetime.combine(td, time(20, 0), tzinfo=ET))
    # Session mix: night 15%, early 10%, core 65%, late 10%
    windows = [
        (s_start, _local(td, "04:00", cal), 0.15),
        (_local(td, "04:00", cal), _local(td, "09:30", cal), 0.10),
        (_local(td, "09:30", cal), _local(td, "16:00", cal), 0.65),
        (_local(td, "16:00", cal), s_end, 0.10),
    ]
    normal_accounts = ["ACC001", "ACC002", "ACC003", "ACC004", "ACC005"]
    venues = ["XNAS", "ARCX", "EDGX", "MEMX", "24EX"]
    tradable = [s for s in secs]

    truth: list[TruthExec] = []

    def new_exec(ts: int, kind: str = "simple", account: str | None = None, sec: dict | None = None,
                 qty: Decimal | None = None, side: str | None = None) -> TruthExec:
        n = len(truth) + 1
        s = sec or rng.choice(tradable)
        t = TruthExec(
            truth_id=f"T{n:07d}", exec_ts=ts, figi=s["figi"], ticker=s["ticker"], cusip=s["cusip"], isin=s["isin"],
            account=account or rng.choice(normal_accounts), side=side or rng.choice(["BUY", "SELL", "BUY", "SELL", "SELL_SHORT"]),
            qty=qty if qty is not None else d(rng.choice([100, 100, 200, 300, 500, 1000, 50, 25, 1500])),
            price=_px(rng, d(s["base_px"])), order_id=f"ORD{n:07d}", venue=rng.choice(venues), kind=kind,
        )
        truth.append(t)
        return t

    # Deterministic boundary executions first (rollover, midnight straddle, renamed ticker at night).
    rename_sec = next(s for s in secs if s["ticker"] == "SYNQ")
    new_exec(s_start, sec=rename_sec)                                         # exactly 21:00:00.000
    new_exec(s_start + 5 * NS_PER_MIN, sec=rename_sec)                        # 21:05 renamed ticker
    midnight = from_datetime(datetime.combine(td, time(0, 0), tzinfo=ET))
    new_exec(midnight - 5 * NS_PER_MIN, sec=secs[0], account="ACC001", side="BUY", qty=d(100))
    new_exec(midnight + 5 * NS_PER_MIN, sec=secs[0], account="ACC001", side="BUY", qty=d(100))

    for _ in range(cfg.n_execs - len(truth)):
        r = rng.random()
        acc = 0.0
        for lo, hi, w in windows:
            acc += w
            if r <= acc:
                break
        ts = rng.randrange(lo, hi) // NS_PER_MS * NS_PER_MS + rng.randrange(0, 1000) * 1000  # us precision
        new_exec(ts)
    truth.sort(key=lambda t: (t.exec_ts, t.truth_id))

    # Average-price blocks: broker fills on the omnibus, OMS books VWAP allocations to two sleeves.
    blocks: list[tuple[str, list[TruthExec], bool]] = []
    for b in range(cfg.n_avgpx_blocks):
        sec = rng.choice(tradable)
        ts0 = rng.randrange(_local(td, "09:30", cal), _local(td, "15:00", cal))
        side = rng.choice(["BUY", "SELL"])
        block_id = f"BLK{b:05d}"
        fills = []
        for k in range(rng.randint(3, 6)):
            t = new_exec(ts0 + k * rng.randint(1, 20) * NS_PER_S, kind="avgpx_fill", account="ACC_OMNI", sec=sec,
                         qty=d(rng.choice([100, 200, 300, 400])), side=side)
            t.block_id = block_id
            t.order_id = block_id
            fills.append(t)
        blocks.append((block_id, fills, rng.random() < cfg.avgpx_short_rate))

    # Fractional retail: street-side whole-share block, OMS books fractional child fills.
    frac_blocks: list[tuple[str, TruthExec]] = []
    for b in range(cfg.n_fractional_blocks):
        sec = rng.choice(tradable)
        ts = rng.randrange(_local(td, "09:30", cal), _local(td, "15:30", cal))
        t = new_exec(ts, kind="street_block", account="ACC008", sec=sec, qty=d(rng.randint(2, 9)), side="BUY")
        t.block_id = f"FRB{b:05d}"
        t.order_id = t.block_id
        frac_blocks.append((t.block_id, t))

    # Pause prints (20:00-21:00 ET): reported by OMS and broker, never cleared in this day's cycles.
    pause_prints = []
    for _ in range(cfg.n_pause_prints):
        ts = rng.randrange(_local(td, "20:05", cal), _local(td, "20:55", cal))
        pause_prints.append(new_exec(ts, kind="pause", account=rng.choice(["ACC001", "ACC002", "ACC003"])))

    # ---- fault assignment ------------------------------------------------------------------
    fault_names = list(cfg.faults)
    simple = [t for t in truth if t.kind == "simple"]
    # Boundary execs (first four) stay clean so their specific assertions are meaningful.
    boundary_ids = {truth_id for truth_id in ("T0000001", "T0000002", "T0000003", "T0000004")}
    for t in simple:
        if t.truth_id in boundary_ids:
            continue
        r = rng.random()
        acc = 0.0
        for name in fault_names:
            acc += cfg.faults[name]
            if r < acc:
                if name == "drop_pb" and t.account not in ("ACC004", "ACC005"):
                    break
                t.fault = name
                break

    expected: list[Expected] = []
    id_map: dict[tuple[str, str], str] = {}
    block_map: dict[tuple[str, str], str] = {}
    late_ids: set[str] = set()
    deliveries: list[Delivery] = []
    seq = [0]

    def deliver(arrival: int, source_id: str, payload: bytes, topic: str) -> None:
        seq[0] += 1
        deliveries.append(Delivery(arrival, seq[0], source_id, "queue", topic, payload))

    OB, BC, OP = "oms_main<->broker_gs_fix", "broker_gs_fix<->clearing_csv", "oms_main<->pb_json"

    # ---- OMS view ----------------------------------------------------------------------------
    side_code = {"BUY": "B", "SELL": "S", "SELL_SHORT": "SS", "SELL_SHORT_EXEMPT": "SSE"}

    def oms_msg(t: TruthExec, *, oms_id: str, qty: Decimal, price: Decimal, account: str, action: str = "N",
                version: int = 1, event_time: int | None = None, broker_exec_id: str | None = None,
                block_id: str | None = None, fractional: bool = False) -> bytes:
        m = {
            "type": "exec", "oms_exec_id": oms_id, "order_id": t.order_id, "account": acct_codes["oms_main"][account],
            "symbol": t.ticker, "side": side_code[t.side], "qty": d_str(qty).rstrip("0").rstrip("."),
            "price": d_str(price), "exec_time": fmt_iso(t.exec_ts), "trade_date": td.isoformat(),
            "action": action, "version": version, "venue": t.venue,
        }
        if broker_exec_id:
            m["broker_exec_id"] = broker_exec_id
        if block_id:
            m["block_id"] = block_id
        if fractional:
            m["fractional"] = True
        if event_time is not None:
            m["event_time"] = fmt_iso(event_time)
        return json.dumps(m, sort_keys=True, separators=(",", ":")).encode()

    for t in truth:
        if t.kind not in ("simple", "pause") or t.fault == "drop_oms":
            if t.fault == "drop_oms":
                expected.append(Expected(OB, "MISSING_INTERNAL", t.truth_id))
                if t.account in ("ACC004", "ACC005"):
                    expected.append(Expected(OP, "MISSING_INTERNAL", t.truth_id))
            continue
        oid = "OX" + t.truth_id[1:]
        id_map[("oms_main", oid)] = t.truth_id
        arr = t.exec_ts + rng.randint(5, 300) * NS_PER_MS
        deliver(arr, "oms_main", oms_msg(t, oms_id=oid, qty=t.qty, price=t.price, account=t.account,
                                         broker_exec_id="V" + t.truth_id[1:]), "src.oms_main")
        if t.fault == "cancel_both":
            deliver(arr + 20 * NS_PER_S, "oms_main", oms_msg(t, oms_id=oid, qty=t.qty, price=t.price, account=t.account,
                                                             action="C", version=2, event_time=t.exec_ts + 20 * NS_PER_S,
                                                             broker_exec_id="V" + t.truth_id[1:]), "src.oms_main")
        if t.kind == "pause":
            expected.append(Expected("oms_main", "SESSION_ANOMALY", t.truth_id))

    for block_id, fills, short in blocks:
        total = sum((f.qty for f in fills), Decimal(0))
        notional = sum((f.qty * f.price for f in fills), Decimal(0))
        vwap = d_round(d_div(notional, total), 4, "ROUND_HALF_UP")
        a1 = d((int(total) // 200) * 100)
        a2 = total - a1
        if short:
            a2 -= 100
            expected.append(Expected(OB, "AGGREGATE_QTY_MISMATCH", block_id))
        last = max(f.exec_ts for f in fills)
        for i, (acct, q) in enumerate((("ACC006", a1), ("ACC007", a2))):
            if q <= 0:
                continue
            oid = f"OA{block_id}-{i}"
            block_map[("oms_main", oid)] = block_id
            pseudo = TruthExec(block_id, last, fills[0].figi, fills[0].ticker, "", "", acct, fills[0].side, q, vwap,
                               block_id, fills[0].venue)
            deliver(last + rng.randint(1, 30) * NS_PER_S, "oms_main",
                    oms_msg(pseudo, oms_id=oid, qty=q, price=vwap, account=acct, block_id=block_id), "src.oms_main")

    for block_id, street in frac_blocks:
        remaining = int(street.qty * 100)  # hundredths of a share
        parts = []
        while remaining > 0:
            p = min(remaining, rng.randint(10, 150))
            parts.append(p)
            remaining -= p
        for i, p in enumerate(parts):
            oid = f"OF{block_id}-{i}"
            block_map[("oms_main", oid)] = block_id
            q = d(f"{p // 100}.{p % 100:02d}")
            deliver(street.exec_ts + rng.randint(1, 500) * NS_PER_MS, "oms_main",
                    oms_msg(street, oms_id=oid, qty=q, price=street.price, account="ACC008", block_id=block_id,
                            fractional=True), "src.oms_main")

    # ---- Broker FIX view ---------------------------------------------------------------------
    fix_seq = [0]
    fix_side = {"BUY": "1", "SELL": "2", "SELL_SHORT": "5", "SELL_SHORT_EXEMPT": "6"}

    def fix_ts(ts: int) -> str:
        dt = to_datetime(ts)
        return dt.strftime(UTC_FIX_FMT) + f".{(ts // NS_PER_MS) % 1000:03d}"

    def fix_exec(t: TruthExec, *, exec_type: str, send_ts: int, qty: Decimal, price: Decimal, side: str,
                 trade_date_tag: date, exec_id: str, ref_id: str | None = None, account: str | None = None,
                 poss_dup_seq: int | None = None) -> bytes:
        if poss_dup_seq is None:
            fix_seq[0] += 1
            msg_seq = fix_seq[0]
        else:
            msg_seq = poss_dup_seq
        dd = derive_dates(t.exec_ts, cal)
        fields = [("35", "8"), ("49", "GSDC"), ("56", "RECON"), ("34", str(msg_seq)), ("52", fix_ts(send_ts))]
        if poss_dup_seq is not None:
            fields.append(("43", "Y"))
        fields += [("17", exec_id), ("150", exec_type), ("39", "2"), ("37", "B" + t.order_id), ("11", t.order_id),
                   ("1", account or acct_codes["broker_gs_fix"][t.account]), ("55", t.ticker), ("54", fix_side[side]),
                   ("32", d_str(qty).rstrip("0").rstrip(".")), ("31", d_str(price)), ("15", "USD"),
                   ("60", fix_ts(t.exec_ts)), ("75", trade_date_tag.strftime("%Y%m%d")),
                   ("715", dd.trade_date.strftime("%Y%m%d")), ("336", dd.session.value), ("30", t.venue)]
        if ref_id:
            fields.append(("19", ref_id))
        if t.block_id:
            fields.append(("526", t.block_id))
        return build_fix_message(fields).encode("latin-1")

    for t in truth:
        vid = "V" + t.truth_id[1:]
        if t.kind == "avgpx_fill":
            id_map[("broker_gs_fix", vid)] = t.truth_id
            block_map[("broker_gs_fix", vid)] = t.block_id or ""
        elif t.kind == "street_block":
            id_map[("broker_gs_fix", vid)] = t.truth_id
            block_map[("broker_gs_fix", vid)] = t.block_id or ""
        else:
            id_map[("broker_gs_fix", vid)] = t.truth_id
        if t.fault == "drop_broker":
            expected.append(Expected(OB, "MISSING_EXTERNAL", t.truth_id))
            expected.append(Expected(BC, "MISSING_INTERNAL", t.truth_id))
            continue
        dd = derive_dates(t.exec_ts, cal)
        local = to_datetime(t.exec_ts, ET)
        tag75 = dd.trade_date
        if dd.session.value == "NIGHT" and local.hour >= 21 and t.kind == "simple" and t.fault is None \
                and rng.random() < cfg.night_td_error_rate:
            tag75 = local.date()  # classic night-session bug: calendar date instead of next trade date
            expected.append(Expected("broker_gs_fix", "TRADE_DATE_MISMATCH", t.truth_id))
        qty, price, side = t.qty, t.price, t.side
        if t.fault == "qty_broker":
            qty = t.qty + 100
            expected += [Expected(OB, "QTY_MISMATCH", t.truth_id), Expected(BC, "QTY_MISMATCH", t.truth_id)]
        elif t.fault == "px_broker":
            price = t.price + d("0.05")
            expected += [Expected(OB, "PRICE_MISMATCH", t.truth_id), Expected(BC, "PRICE_MISMATCH", t.truth_id)]
        elif t.fault == "side_broker":
            side = "SELL" if t.side == "BUY" else "BUY"
            expected += [Expected(OB, "SIDE_MISMATCH", t.truth_id), Expected(BC, "SIDE_MISMATCH", t.truth_id)]
        elif t.fault == "cancel_broker_only":
            expected.append(Expected(OB, "MISSING_EXTERNAL", t.truth_id))
        if t.kind == "pause":
            expected.append(Expected("broker_gs_fix", "SESSION_ANOMALY", t.truth_id))
            # Clearing's final cycle declares completeness through 21:00 and never clears the pause print.
            expected.append(Expected(BC, "MISSING_EXTERNAL", t.truth_id))

        delay = rng.randint(50, 2000) * NS_PER_MS
        if t.fault == "late_broker":
            delay = cfg.oms_broker_grace_ns + rng.randint(60, 600) * NS_PER_S
            late_ids.add(t.truth_id)
        send = t.exec_ts + delay
        first_qty = qty
        if t.fault in ("amend_broker", "late_amend_broker"):
            first_qty = qty + 50  # wrong first print, corrected by an AMEND (G)
        acct = "GS-OMNI" if t.kind == "avgpx_fill" else None
        deliver(send, "broker_gs_fix", fix_exec(t, exec_type="F", send_ts=send, qty=first_qty, price=price, side=side,
                                                trade_date_tag=tag75, exec_id=vid, account=acct), "src.broker_gs_fix")
        if t.fault == "fix_resend":
            deliver(send + 3 * NS_PER_S, "broker_gs_fix",
                    fix_exec(t, exec_type="F", send_ts=send, qty=first_qty, price=price, side=side,
                             trade_date_tag=tag75, exec_id=vid, account=acct, poss_dup_seq=fix_seq[0]),
                    "src.broker_gs_fix")
        if t.fault in ("amend_broker", "late_amend_broker"):
            amend_at = send + (30 * NS_PER_S if t.fault == "amend_broker"
                               else cfg.oms_broker_grace_ns + rng.randint(60, 300) * NS_PER_S)
            if t.fault == "late_amend_broker":
                late_ids.add(t.truth_id)
            deliver(amend_at, "broker_gs_fix",
                    fix_exec(t, exec_type="G", send_ts=amend_at, qty=qty, price=price, side=side,
                             trade_date_tag=tag75, exec_id=vid + "-C1", ref_id=vid, account=acct),
                    "src.broker_gs_fix")
        if t.fault in ("cancel_both", "cancel_broker_only"):
            cxl_at = send + 25 * NS_PER_S
            deliver(cxl_at, "broker_gs_fix",
                    fix_exec(t, exec_type="H", send_ts=cxl_at, qty=qty, price=price, side=side,
                             trade_date_tag=tag75, exec_id=vid + "-X1", ref_id=vid, account=acct),
                    "src.broker_gs_fix")

    # FIX heartbeats (35=0): SendingTime proves the broker's progress up to SendingTime - lag bound.
    hb_until = s_end + 70 * NS_PER_MIN
    t_hb = s_start
    while t_hb <= hb_until:
        # Heartbeat clock = the source's own clock; the enricher subtracts the source's configured
        # max_out_of_order (sources.yaml) when turning it into a watermark.
        fix_seq[0] += 1
        msg = build_fix_message([("35", "0"), ("49", "GSDC"), ("56", "RECON"), ("34", str(fix_seq[0])),
                                 ("52", fix_ts(t_hb))]).encode("latin-1")
        deliver(t_hb, "broker_gs_fix", msg, "src.broker_gs_fix")
        oms_hb = json.dumps({"type": "heartbeat", "ts": fmt_iso(t_hb)}).encode()
        deliver(t_hb, "oms_main", oms_hb, "src.oms_main")
        if (t_hb - s_start) % (2 * cfg.heartbeat_every_ns) == 0:
            pb_hb = json.dumps({"hb": {"asOf": fmt_iso(t_hb)}}).encode()
            deliver(t_hb, "pb_json", pb_hb, "src.pb_json")
        t_hb += cfg.heartbeat_every_ns

    # ---- Clearing view (intraday cycles) -----------------------------------------------------
    cutoffs = [_local(td, hhmm, cal) for hhmm in cfg.clearing_cycles_local]
    cleared = [t for t in truth if t.kind != "pause" and t.fault not in ("drop_clearing", "cancel_both", "cancel_broker_only")]
    for t in truth:
        if t.fault == "drop_clearing":
            expected.append(Expected(BC, "MISSING_EXTERNAL", t.truth_id))
    cycle_rows: list[list[tuple[TruthExec, str]]] = [[] for _ in cutoffs]
    for t in cleared:
        k = next(i for i, c in enumerate(cutoffs) if t.exec_ts <= c)
        if k + 1 < len(cutoffs) and cutoffs[k] - t.exec_ts < 2 * NS_PER_MIN and rng.random() < cfg.clearing_spill_rate:
            k += 1  # near-cutoff spill: shows up one cycle late (TIMING_DIFFERENCE, never a break)
        cycle_rows[k].append((t, "1"))
        if t.fault == "dup_clearing_conflict" and k + 1 < len(cutoffs):
            cycle_rows[k + 1].append((t, "DUP"))
            expected.append(Expected("clearing_csv", "DUPLICATE", t.truth_id))
    clr_side = {"BUY": "B", "SELL": "S", "SELL_SHORT": "SS", "SELL_SHORT_EXEMPT": "SX"}
    header = "control_num,exec_id,cusip,side,qty,price,trade_date,settle_date,clearing_member,account,exec_time_utc,status,record_version"
    from recon.dates import settle_date
    from recon.model import SettlementCycle
    for k, rows in enumerate(cycle_rows):
        lines = [header]
        total = Decimal(0)
        for t, tag in sorted(rows, key=lambda x: (x[0].exec_ts, x[0].truth_id)):
            dd = derive_dates(t.exec_ts, cal)
            sd = settle_date(dd.trade_date, SettlementCycle.T1, cal)
            vid = "V" + t.truth_id[1:]
            id_map[("clearing_csv", vid)] = t.truth_id
            qty = t.qty + (7 if tag == "DUP" else 0)
            total += qty
            lines.append(",".join([
                f"C{k:02d}{t.truth_id[1:]}", vid, t.cusip, clr_side[t.side], d_str(qty).rstrip("0").rstrip("."),
                d_str(t.price), dd.trade_date.isoformat(), sd.isoformat() if sd else "", "0161",
                acct_codes["clearing_csv"][t.account], fmt_iso(t.exec_ts), "ACCEPTED", "1",
            ]))
        name = f"clr_{td:%Y%m%d}_c{k:02d}.csv"
        seq[0] += 1
        deliveries.append(Delivery(cutoffs[k] + cfg.clearing_delivery_delay_ns, seq[0], "clearing_csv", "file",
                                   payload=("\n".join(lines) + "\n").encode(), file_name=name,
                                   marker={"record_count": len(rows), "total_qty": format(total, "f"),
                                           "cutoff_ts_utc": cutoffs[k], "cycle": f"c{k:02d}",
                                           **({"complete_through_ts_utc": s_end + 60 * NS_PER_MIN}
                                              if k == len(cutoffs) - 1 else {})}))

    # ---- Prime broker view (ACC004/ACC005, natural-key matching, no shared IDs) --------------
    for t in truth:
        if t.kind != "simple" or t.account not in ("ACC004", "ACC005"):
            continue
        if t.fault == "drop_pb":
            expected.append(Expected(OP, "MISSING_EXTERNAL", t.truth_id))
            continue
        if t.fault in ("cancel_both",):
            continue
        ref = "PB" + t.truth_id[1:]
        id_map[("pb_json", ref)] = t.truth_id
        local = to_datetime(t.exec_ts, ET)
        off = local.utcoffset() or timedelta(0)
        sign = "-" if off < timedelta(0) else "+"
        offm = abs(int(off.total_seconds())) // 60
        executed = local.strftime("%Y-%m-%dT%H:%M:%S") + f".{(t.exec_ts // 1000) % 1_000_000:06d}{sign}{offm // 60:02d}:{offm % 60:02d}"
        dd = derive_dates(t.exec_ts, cal)
        msg = {"confirm": {"ref": ref, "isin": t.isin, "acct": acct_codes["pb_json"][t.account],
                           "direction": {"BUY": "BUY", "SELL": "SELL", "SELL_SHORT": "SHORT",
                                         "SELL_SHORT_EXEMPT": "SHORT_EXEMPT"}[t.side],
                           "quantity": int(t.qty),
                           "px": d_str(t.price)[:-4], "executedAt": executed,
                           "tradeDate": dd.trade_date.strftime("%Y%m%d"), "ccy": "USD"}}
        deliver(t.exec_ts + rng.randint(1, 30) * NS_PER_S, "pb_json",
                json.dumps(msg, sort_keys=True, separators=(",", ":")).encode(), "src.pb_json")
        if t.fault == "drop_oms":
            pass  # already labeled MISSING_INTERNAL on OP

    # cancel_both on PB-scope accounts: OMS cancels, PB never sees it -> no break.
    deliveries.sort()
    return SyntheticDay(cfg, truth, deliveries, expected, id_map, block_map, late_ids, s_start, s_end, cutoffs)
