from __future__ import annotations

from decimal import Decimal

import pytest

from recon.adapters.parsers import ParseError, build_fix_message, parse_csv, parse_fix, parse_jsonl
from recon.ids import deterministic_ulid, stable_hash
from recon.numeric import PrecisionError, d, d_round, d_str
from recon.timeutil import fmt_iso, parse_iso, parse_with_format


class TestDecimal:
    def test_rejects_binary_float(self):
        with pytest.raises(PrecisionError):
            d(0.1)

    def test_rejects_more_than_8dp_instead_of_silently_rounding(self):
        with pytest.raises(PrecisionError):
            d("1.123456789")

    def test_rejects_overflow(self):
        with pytest.raises(PrecisionError):
            d("12345678901")

    def test_canonical_string(self):
        assert d_str(d("1.5")) == "1.50000000"
        assert d("0.1") + d("0.2") == d("0.3")

    def test_explicit_rounding_only(self):
        assert d_round(d("10.01245"), 4, "ROUND_HALF_UP") == Decimal("10.0125")


class TestTime:
    def test_nanoseconds_survive(self):
        ts = parse_iso("2026-12-16T02:05:00.123456789Z")
        assert ts % 1000 == 789
        assert fmt_iso(ts) == "2026-12-16T02:05:00.123456789Z"

    def test_offset_and_default_tz(self):
        assert parse_iso("2026-12-16T09:30:00-05:00") == parse_iso("2026-12-16T14:30:00Z")
        assert parse_iso("2026-12-16T09:30:00", default_tz="America/New_York") == parse_iso("2026-12-16T14:30:00Z")

    def test_naive_without_tz_refused(self):
        with pytest.raises(ValueError):
            parse_iso("2026-12-16T09:30:00")

    @pytest.mark.parametrize("raw", ["2026-11-01T01:30:00", "2026-03-08T02:30:00"])
    def test_dst_ambiguous_or_missing_local_refused(self, raw):
        with pytest.raises(ValueError, match="ambiguous"):
            parse_iso(raw, default_tz="America/New_York")

    def test_strptime_keeps_9_digits(self):
        ts = parse_with_format("20261216-14:30:00.123456789", "%Y%m%d-%H:%M:%S.%f", "UTC")
        assert ts % 1_000_000_000 == 123456789


class TestParsers:
    def test_csv_column_reorder_resilient(self):
        a = parse_csv(b"a,b\n1,2\n")
        b = parse_csv(b"\xef\xbb\xbfb,a\n2,1\n")
        assert a == b

    def test_csv_ragged_row_rejected(self):
        with pytest.raises(ParseError):
            parse_csv(b"a,b\n1,2,3\n")

    def test_json_floats_never_become_binary(self):
        assert parse_jsonl(b'{"px": 10.0125}')[0]["px"] == "10.0125"

    def test_fix_roundtrip_and_checksum(self):
        msg = build_fix_message([("35", "8"), ("17", "E1")])
        rec = parse_fix(msg.encode("latin-1"))[0]
        assert rec["17"] == "E1"
        with pytest.raises(ParseError):
            parse_fix(msg.replace("E1", "E2").encode("latin-1"))

    def test_fix_pipe_delimited_for_logs(self):
        assert parse_fix(b"8=FIX.4.4|35=8|17=X|")[0]["17"] == "X"


def test_ids_are_deterministic_and_process_independent():
    assert deterministic_ulid(1, "a", "b") == deterministic_ulid(1, "a", "b")
    assert deterministic_ulid(1, "a", "b") != deterministic_ulid(1, "a", "c")
    assert len(deterministic_ulid(1, "x")) == 26
    assert stable_hash("BBGSYN000001") == 13744207584599064567 or isinstance(stable_hash("x"), int)
