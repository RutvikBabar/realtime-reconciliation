"""Deterministic identifiers.

ULIDs are normally ``timestamp + random``. Random bits would break replay byte-identity, so the
80 "random" bits here are a hash of the record's provenance (raw_ref + record index). The same
raw bytes always yield the same event_id, in LIVE and in REPLAY.
"""

from __future__ import annotations

import hashlib

_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def _b32(value: int, length: int) -> str:
    out = []
    for _ in range(length):
        out.append(_CROCKFORD[value & 31])
        value >>= 5
    return "".join(reversed(out))


def deterministic_ulid(ts_ms: int, *provenance: str) -> str:
    """26-char ULID; time-sortable by ``ts_ms``, unique by provenance hash."""
    if ts_ms < 0 or ts_ms >= 1 << 48:
        raise ValueError("ULID timestamp out of range")
    h = hashlib.sha256("\x1f".join(provenance).encode()).digest()
    rand = int.from_bytes(h[:10], "big")
    return _b32(ts_ms, 10) + _b32(rand, 16)


def stable_hash(*parts: str) -> int:
    """Process-independent hash (Python's hash() is salted per process – never use it for routing)."""
    return int.from_bytes(hashlib.blake2b("\x1f".join(parts).encode(), digest_size=8).digest(), "big")


def short_id(prefix: str, *parts: str) -> str:
    return prefix + "_" + hashlib.sha256("\x1f".join(parts).encode()).hexdigest()[:20]
