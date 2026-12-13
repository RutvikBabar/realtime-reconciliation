"""Fixed-point Decimal(18,8) helpers. Binary floats are rejected at the boundary."""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation, localcontext

SCALE = Decimal("0.00000001")
MAX_ABS = Decimal("9999999999.99999999")  # 10 integer digits + 8 fractional = 18


class PrecisionError(ValueError):
    pass


def d(value: object) -> Decimal:
    """Parse a value into Decimal(18,8). Floats are refused: they have already lost precision."""
    if isinstance(value, bool):
        raise PrecisionError(f"bool is not a decimal: {value!r}")
    if isinstance(value, float):
        raise PrecisionError(f"binary float not allowed for financial values: {value!r}")
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, int):
        dec = Decimal(value)
    elif isinstance(value, str):
        s = value.strip().replace(",", "")
        if not s:
            raise PrecisionError("empty decimal string")
        try:
            dec = Decimal(s)
        except InvalidOperation as exc:
            raise PrecisionError(f"not a decimal: {value!r}") from exc
    else:
        raise PrecisionError(f"unsupported decimal type {type(value).__name__}")
    if not dec.is_finite():
        raise PrecisionError(f"non-finite decimal: {value!r}")
    with localcontext() as ctx:
        ctx.prec = 38
        q = dec.quantize(SCALE, rounding=ROUND_HALF_EVEN)
    if abs(q) > MAX_ABS:
        raise PrecisionError(f"value exceeds Decimal(18,8): {value!r}")
    if q != dec:
        # Silently dropping digits beyond 8dp would hide source precision bugs.
        raise PrecisionError(f"value has more than 8 decimal places: {value!r}")
    return q


def d_round(value: Decimal, places: int, rounding: str = ROUND_HALF_EVEN) -> Decimal:
    """Explicit rounding (e.g. counterparty VWAP rounding). Only place rounding is allowed."""
    with localcontext() as ctx:
        ctx.prec = 38
        return value.quantize(Decimal(1).scaleb(-places), rounding=rounding)


def d_div(num: Decimal, den: Decimal) -> Decimal:
    """Division quantized back to 8dp (used for VWAP)."""
    if den == 0:
        raise ZeroDivisionError("decimal division by zero")
    with localcontext() as ctx:
        ctx.prec = 38
        return (num / den).quantize(SCALE, rounding=ROUND_HALF_EVEN)


def d_str(value: Decimal) -> str:
    """Canonical string form: always 8dp, no exponent. Stable for hashing and byte-identical replay."""
    return format(value.quantize(SCALE), "f")


ZERO = d(0)
