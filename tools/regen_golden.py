"""Regenerate golden expected outputs: mappings/fixtures/<source>/<input> -> <input>.expected.jsonl.

Golden files are reviewed in code review: a diff here means a mapping changed behaviour.
Usage: python tools/regen_golden.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from recon.adapters.mapping import MappingError, MappingSpec
from recon.adapters.parsers import ParseError, get_parser
from recon.adapters.validate import ValidationError, validate_event
from recon.model import Mode

ROOT = Path(__file__).resolve().parents[1]


def render(source_id: str, path: Path) -> list[str]:
    spec = MappingSpec.load(ROOT / "mappings" / f"{source_id}.yaml")
    out = []
    try:
        records = get_parser(spec.fmt)(path.read_bytes())
    except ParseError as exc:
        return [json.dumps({"dlq": f"parse: {exc}"})]
    for i, rec in enumerate(records):
        ref = f"archive://fixtures/{source_id}/{path.name}#{i}"
        try:
            ev = spec.map_record(rec, run_id="golden", mode=Mode.LIVE, raw_ref=ref, ingest_batch_id="golden",
                                 ingest_ts_utc=0)
            if ev is None:
                out.append(json.dumps({"skipped": i}))
                continue
            validate_event(ev)
            out.append(ev.to_json())
        except (MappingError, ValidationError, ValueError) as exc:
            out.append(json.dumps({"dlq": f"{type(exc).__name__}: {exc}", "index": i}, sort_keys=True))
    return out


def fixtures() -> list[tuple[str, Path]]:
    out = []
    for d in sorted((ROOT / "mappings" / "fixtures").iterdir()):
        for f in sorted(d.iterdir()):
            if not f.name.endswith(".expected.jsonl"):
                out.append((d.name, f))
    return out


def main() -> int:
    for source_id, path in fixtures():
        target = path.with_name(path.name + ".expected.jsonl")
        target.write_text("\n".join(render(source_id, path)) + "\n", encoding="utf-8", newline="\n")
        print(f"wrote {target.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
