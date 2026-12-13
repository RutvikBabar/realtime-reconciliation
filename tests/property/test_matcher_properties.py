"""Property-based invariants: idempotency under redelivery, order-independence, cascade invariants."""

from __future__ import annotations

from hypothesis import given, settings
from hypothesis import strategies as st

from recon.model import Action
from tests.helpers import MIN, SEC, ex, open_types, pm, wm_all

N = 12


def _pairs():
    evs = []
    for i in range(N):
        evs.append(ex("oms_main", f"OX{i}", t=i * SEC, qty=str(100 + i), alt={"broker_exec_id": f"V{i}"}))
        evs.append(ex("broker_gs_fix", f"V{i}", t=i * SEC, qty=str(100 + i)))
    return evs


def _match_ids(p):
    return sorted(m for ps in p.pairs.values() for m in ps.matches)


@settings(max_examples=60, deadline=None)
@given(st.permutations(list(range(2 * N))))
def test_order_independence_within_grace(perm):
    base = _pairs()
    a, b = pm(), pm()
    for e in base:
        a.apply(e)
    for i in perm:
        b.apply(base[i])
    for e in wm_all(N * SEC + 1 * MIN, sources=("oms_main", "broker_gs_fix")):
        a.apply(e)
        b.apply(e)
    assert _match_ids(a) == _match_ids(b)
    assert open_types(a) == open_types(b) == []


@settings(max_examples=40, deadline=None)
@given(st.lists(st.integers(min_value=0, max_value=2 * N - 1), max_size=30))
def test_idempotent_under_at_least_once_redelivery(dups):
    base = _pairs()
    once, twice = pm(), pm()
    for e in base:
        once.apply(e)
    stream = list(base)
    for i in dups:  # redeliver arbitrary events again, later in the stream
        stream.append(base[i])
    for e in stream:
        twice.apply(e)
    assert once.out == twice.out
    assert _match_ids(once) == _match_ids(twice)


@settings(max_examples=40, deadline=None)
@given(st.sets(st.integers(min_value=0, max_value=N - 1), max_size=N))
def test_cancel_cascade_never_orphans_a_leg(cancelled):
    """After cancelling broker legs, every surviving OMS leg is either matched or eventually broken."""
    p = pm()
    for e in _pairs():
        p.apply(e)
    for i in sorted(cancelled):
        p.apply(ex("broker_gs_fix", f"V{i}", t=i * SEC, qty=str(100 + i), action=Action.CANCEL, version=2,
                   src_ts=30 * SEC))
    for e in wm_all(10 * MIN, sources=("oms_main", "broker_gs_fix")):
        p.apply(e)
    ob = p.pairs["oms_main<->broker_gs_fix"]
    for (src, eid), item in ob.items.items():
        if src == "oms_main":
            assert item.match_id is not None or item.broke_missing, eid
    assert open_types(p).count("MISSING_EXTERNAL") == len(cancelled)
