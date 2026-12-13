"""Format parsers: bytes -> source-native records (dict[str, str]).

MVP core: CSV (header-based), JSON / JSON-lines, FIX tag=value (4.2/4.4/5.0).
"""

from __future__ import annotations

import csv
import io
import json
from collections.abc import Callable
from typing import Any

SOH = "\x01"


class ParseError(ValueError):
    pass


Record = dict[str, Any]


def parse_csv(raw: bytes, *, delimiter: str = ",") -> list[Record]:
    text = raw.decode("utf-8-sig")  # tolerate BOM
    reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    try:
        header = next(reader)
    except StopIteration:
        return []
    header = [h.strip() for h in header]
    if len(set(header)) != len(header):
        raise ParseError(f"duplicate CSV header columns: {header}")
    out: list[Record] = []
    for line_no, row in enumerate(reader, start=2):
        if not row or all(not c.strip() for c in row):
            continue
        if len(row) != len(header):
            raise ParseError(f"line {line_no}: {len(row)} columns, header has {len(header)}")
        out.append({h: v.strip() for h, v in zip(header, row, strict=True)})
    return out


def parse_jsonl(raw: bytes) -> list[Record]:
    text = raw.decode("utf-8-sig").strip()
    if not text:
        return []
    if text.startswith("["):
        data = json.loads(text, parse_float=str)  # never let JSON floats become binary floats
        if not all(isinstance(x, dict) for x in data):
            raise ParseError("JSON array must contain objects")
        return data
    out = []
    for i, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            obj = json.loads(line, parse_float=str)
        except json.JSONDecodeError as exc:
            raise ParseError(f"line {i}: {exc}") from exc
        if not isinstance(obj, dict):
            raise ParseError(f"line {i}: not an object")
        out.append(obj)
    return out


def _fix_checksum(msg_without_10: str) -> str:
    return f"{sum(msg_without_10.encode('latin-1')) % 256:03d}"


def parse_fix_message(text: str, *, verify_checksum: bool = True) -> Record:
    sep = SOH if SOH in text else "|"
    parts = [p for p in text.strip().strip(sep).split(sep) if p]
    rec: Record = {}
    for p in parts:
        if "=" not in p:
            raise ParseError(f"bad FIX field {p!r}")
        tag, val = p.split("=", 1)
        if not tag.isdigit():
            raise ParseError(f"non-numeric FIX tag {tag!r}")
        # Repeating groups: keep first occurrence; group-aware parsing is a Phase 8 extension.
        rec.setdefault(tag, val)
    if "35" not in rec:
        raise ParseError("FIX message without MsgType(35)")
    if verify_checksum and "10" in rec and sep == SOH:
        body = text.strip()
        idx = body.rfind(SOH + "10=")
        if idx >= 0 and _fix_checksum(body[: idx + 1]) != rec["10"]:
            raise ParseError("FIX checksum mismatch")
    return rec


def parse_fix(raw: bytes) -> list[Record]:
    text = raw.decode("latin-1")
    return [parse_fix_message(line) for line in text.splitlines() if line.strip()]


def build_fix_message(fields: list[tuple[str, str]], *, begin: str = "FIX.4.4") -> str:
    """Encoder used by the synthetic generator and golden fixtures (BodyLength + CheckSum included)."""
    body = "".join(f"{t}={v}{SOH}" for t, v in fields)
    head = f"8={begin}{SOH}9={len(body.encode('latin-1'))}{SOH}"
    msg = head + body
    return msg + f"10={_fix_checksum(msg)}{SOH}"


PARSERS: dict[str, Callable[[bytes], list[Record]]] = {
    "csv": parse_csv,
    "jsonl": parse_jsonl,
    "json": parse_jsonl,
    "fix": parse_fix,
}


def get_parser(fmt: str) -> Callable[[bytes], list[Record]]:
    try:
        return PARSERS[fmt]
    except KeyError as exc:
        raise ValueError(f"no parser for format {fmt!r} (Phase 8: xml, iso20022, fixed-width)") from exc
