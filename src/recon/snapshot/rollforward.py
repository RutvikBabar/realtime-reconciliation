"""Pause-window (20:00-21:00 ET) position and cash roll-forward invariants (plan §7.6).

    EOD_TD(T) = SOD_TD(T) + sum(net executions with derived_trade_date = T) + corp_actions(T)
    EOD_SD(T) = SOD_SD(T) + sum(net executions with derived_settle_date = T)

Checking TD and SD separately separates execution breaks (TD wrong) from settlement fails (TD right,
SD wrong). Pure functions over plain rows: the same code runs over ClickHouse query results.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

Key = tuple[str, str]  # (canonical_account_id, figi)


@dataclass(frozen=True)
class PositionBreak:
    account: str
    figi: str
    basis: str            # TD | SD
    expected: Decimal
    reported: Decimal

    @property
    def diff(self) -> Decimal:
        return self.reported - self.expected


def _signed(row: dict[str, Any]) -> Decimal:
    q = Decimal(row["qty"])
    return q if row["side"] == "BUY" else -q


def net_by_key(executions: Iterable[dict[str, Any]], date_field: str, d: str) -> dict[Key, Decimal]:
    out: dict[Key, Decimal] = defaultdict(Decimal)
    for r in executions:
        if r.get(date_field) == d and r.get("action") not in ("CANCEL", "BUST"):
            out[(r["canonical_account_id"], r["figi"])] += _signed(r)
    return out


def roll_forward(
    *,
    business_date: str,
    sod: dict[Key, tuple[Decimal, Decimal]],         # key -> (td_qty, sd_qty), net long(+)/short(-)
    eod_reported: dict[Key, tuple[Decimal, Decimal]],
    executions: Iterable[dict[str, Any]],             # latest canonical rows (one source of truth: internal books)
    corp_actions: dict[Key, Decimal] | None = None,
    tolerance: Decimal = Decimal(0),
) -> list[PositionBreak]:
    rows = list(executions)
    td_flow = net_by_key(rows, "derived_trade_date", business_date)
    sd_flow = net_by_key(rows, "derived_settle_date", business_date)
    ca = corp_actions or {}
    breaks = []
    for key in sorted(set(sod) | set(eod_reported) | set(td_flow) | set(sd_flow) | set(ca)):
        sod_td, sod_sd = sod.get(key, (Decimal(0), Decimal(0)))
        rep_td, rep_sd = eod_reported.get(key, (Decimal(0), Decimal(0)))
        exp_td = sod_td + td_flow.get(key, Decimal(0)) + ca.get(key, Decimal(0))
        exp_sd = sod_sd + sd_flow.get(key, Decimal(0))
        if abs(rep_td - exp_td) > tolerance:
            breaks.append(PositionBreak(key[0], key[1], "TD", exp_td, rep_td))
        if abs(rep_sd - exp_sd) > tolerance:
            breaks.append(PositionBreak(key[0], key[1], "SD", exp_sd, rep_sd))
    return breaks


def cash_roll_forward(*, business_date: str, sod_cash: dict[str, Decimal], eod_reported: dict[str, Decimal],
                      executions: Iterable[dict[str, Any]], tolerance: Decimal = Decimal("0.01")) -> dict[str, Decimal]:
    """Settlement-date cash: buys debit, sells credit on derived_settle_date. Returns account -> diff."""
    flow: dict[str, Decimal] = defaultdict(Decimal)
    for r in executions:
        if r.get("derived_settle_date") == business_date and r.get("action") not in ("CANCEL", "BUST"):
            amt = Decimal(r["qty"]) * Decimal(r["price"])
            flow[r["canonical_account_id"]] += -amt if r["side"] == "BUY" else amt
    out = {}
    for acct in sorted(set(sod_cash) | set(eod_reported) | set(flow)):
        diff = eod_reported.get(acct, Decimal(0)) - (sod_cash.get(acct, Decimal(0)) + flow.get(acct, Decimal(0)))
        if abs(diff) > tolerance:
            out[acct] = diff
    return out
