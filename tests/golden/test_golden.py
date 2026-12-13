"""Golden-file tests: raw sample -> staging canonical output, for every adapter mapping."""

from __future__ import annotations

import pytest

from tools.regen_golden import fixtures, render


@pytest.mark.parametrize(("source_id", "path"), fixtures(), ids=lambda v: getattr(v, "name", v))
def test_golden(source_id, path):
    expected = path.with_name(path.name + ".expected.jsonl").read_text(encoding="utf-8").splitlines()
    assert render(source_id, path) == expected, "mapping output changed: review, then run tools/regen_golden.py"


def test_every_mapping_has_fixtures(root):
    mapped = {p.stem for p in (root / "mappings").glob("*.yaml")}
    with_fixtures = {s for s, _ in fixtures()}
    assert mapped <= with_fixtures
