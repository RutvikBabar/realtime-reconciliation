"""Reference data: effective-dated symbology, account cross-reference, venue master.

System of record is PostgreSQL (migrations/postgres/001_init.sql: refdata_*); YAML under
config/refdata is the dev/demo seed. Both load into the same immutable in-memory cache.
All effective dates are TRADE dates (K-32).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml

from recon.config import file_version

OPEN_END = date(9999, 12, 31)
OPEN_START = date(1900, 1, 1)


class UnmappedSymbolError(LookupError):
    pass


class UnmappedAccountError(LookupError):
    pass


@dataclass(frozen=True, slots=True)
class Security:
    figi: str
    ticker: str
    cusip: str
    isin: str


@dataclass(frozen=True, slots=True)
class _Span:
    start: date
    end: date
    value: str


def _pick(spans: list[_Span], d: date) -> str | None:
    hits = [s.value for s in spans if s.start <= d <= s.end]
    if len(set(hits)) > 1:
        raise LookupError(f"overlapping effective-dated entries on {d}: {hits}")
    return hits[0] if hits else None


_KNOWN_MICS = {"XNAS", "XNYS", "ARCX", "EDGX", "EDGA", "BATS", "BATY", "MEMX", "24EX", "IEXG", "XBOS", "XPHL"}
_VENUE_ALIASES = {"NSDQ": "XNAS", "Q": "XNAS", "ARCA": "ARCX", "P": "ARCX", "24X": "24EX", "MEMX": "MEMX", "K": "EDGX"}


class RefData:
    def __init__(self, version: str) -> None:
        self.version = version
        self.securities: dict[str, Security] = {}
        self._sym: dict[tuple[str, str], list[_Span]] = defaultdict(list)
        self._ticker_hist: dict[str, list[_Span]] = defaultdict(list)
        self._acct: dict[tuple[str, str], list[_Span]] = defaultdict(list)
        self.account_parent: dict[str, str] = {}

    # ---- loading ------------------------------------------------------------------------------
    @classmethod
    def from_yaml(cls, symbology: str | Path, accounts: str | Path) -> RefData:
        symbology, accounts = Path(symbology), Path(accounts)
        sym = yaml.safe_load(symbology.read_text(encoding="utf-8"))
        acc = yaml.safe_load(accounts.read_text(encoding="utf-8"))
        rd = cls(f"{sym['version']}#{file_version(symbology)}/{acc['version']}#{file_version(accounts)}")
        overridden = {(o["id_type"], o["source_symbol"]) for o in sym.get("overrides") or []}
        for s in sym["securities"]:
            sec = Security(s["figi"], s["ticker"], s["cusip"], s["isin"])
            rd.securities[sec.figi] = sec
            for id_type, value in (("TICKER", sec.ticker), ("CUSIP", sec.cusip), ("ISIN", sec.isin), ("FIGI", sec.figi)):
                if (id_type, value) not in overridden:
                    rd._sym[(id_type, value)].append(_Span(OPEN_START, OPEN_END, sec.figi))
        for o in sym.get("overrides") or []:
            start = date.fromisoformat(o["effective_from"]) if o.get("effective_from") else OPEN_START
            end = date.fromisoformat(o["effective_to"]) if o.get("effective_to") else OPEN_END
            rd._sym[(o["id_type"], o["source_symbol"])].append(_Span(start, end, o["figi"]))
            if o["id_type"] == "TICKER":
                rd._ticker_hist[o["figi"]].append(_Span(start, end, o["source_symbol"]))
        for c in acc.get("canonical") or []:
            if c.get("parent"):
                rd.account_parent[c["id"]] = c["parent"]
        for source_id, m in acc["xref"].items():
            for code, entry in m.items():
                if isinstance(entry, dict):
                    start = date.fromisoformat(entry["effective_from"]) if entry.get("effective_from") else OPEN_START
                    end = date.fromisoformat(entry["effective_to"]) if entry.get("effective_to") else OPEN_END
                    rd._acct[(source_id, str(code))].append(_Span(start, end, entry["canonical"]))
                else:
                    rd._acct[(source_id, str(code))].append(_Span(OPEN_START, OPEN_END, str(entry)))
        return rd

    # ---- lookups ------------------------------------------------------------------------------
    def resolve_symbol(self, symbol: str, id_type: str, trade_date: date) -> Security:
        figi = _pick(self._sym.get((id_type, symbol), []), trade_date)
        if figi is None:
            raise UnmappedSymbolError(f"{id_type} {symbol!r} unmapped on trade date {trade_date}")
        return self.securities[figi]

    def ticker_on(self, figi: str, trade_date: date) -> str:
        t = _pick(self._ticker_hist.get(figi, []), trade_date)
        return t or self.securities[figi].ticker

    def resolve_account(self, source_id: str, code: str, trade_date: date) -> str:
        acct = _pick(self._acct.get((source_id, code), []), trade_date)
        if acct is None:
            raise UnmappedAccountError(f"{source_id} account {code!r} unmapped on {trade_date}")
        return acct

    def root_account(self, canonical: str) -> str:
        seen = set()
        while canonical in self.account_parent and canonical not in seen:
            seen.add(canonical)
            canonical = self.account_parent[canonical]
        return canonical

    @staticmethod
    def resolve_venue(raw: str | None, default: str | None = None) -> str | None:
        if raw is None:
            return default
        v = raw.strip().upper()
        if v in _KNOWN_MICS:
            return v
        return _VENUE_ALIASES.get(v, default)
